# Semantic-layer interoperability: import, reconcile, export

> **Status: proposed. A design; nothing in it ships.** Every command, tag key, directory, code and
> track step below is a sketch until it is built. Names not yet fixed elsewhere are marked
> "(name pending: Kyle)". Phases and dependencies only, no estimates.
>
> This page is Publisher's one story for working with other semantic layers: import their model
> into Malloy, prove the numbers match, add what they lack, and export back. It gathers what the
> [dbt roadmap](dbt-roadmap.md) says about the importer, Apache Ossie and Snowflake semantic views,
> and ties it to [inputs](inputs.md) (how a source's data is supplied), the
> [testing design](testing-design.md) (how a claim is checked), the [check format](check-format.md)
> (how a finding is reported) and [materialization](materialization.md). It adds one front end
> none of them covers: Databricks metric views. The dbt-specific parts (the dbt project in a
> package, run hooks, the jaffle-shop mappings, eject) stay in the dbt roadmap.

## 1. The story and its rules

A team that already has a semantic layer should be able to:

1. **Import** it: get a Malloy package whose sources, joins, dimensions and measures are the
   upstream model's, with every upstream table held to a contract.
2. **Prove** it: run tests that compare each imported measure with the upstream engine's own
   answer, number by number.
3. **Add** what the upstream layer lacks: nesting, governance (givens, `#(authorize)`,
   `#(access_filter)`, `#(classification)`, curation), agent access over MCP, reports, and
   materialization with routing.
4. **Export** back, where the team keeps other tools on the upstream layer: a lossy, reported
   translation of the Malloy model into the upstream format.

Three rules hold across every front end. Each is stated here once; the sections below apply them.

- **Rule 1: every import emits contracts in the house style.** An upstream relation the import
  reads is an input with a contract, exactly as [inputs](inputs.md) defines one: a declared Malloy
  `type:` the source reads with `conn.table('<path>')::T`. For dbt alone, that later becomes a
  `virtual()` handle; for Snowflake, Databricks and Ossie imports, `table()::T` is the final form,
  since inputs has no `virtual()` spelling for a plain table read
  ([inputs §2](inputs.md#2-contracts)). Where the files live is [open item 1](#12-decided-and-open)
  ([section 3](#3-every-import-emits-contracts)).
- **Rule 2: every import ships reconciliation tests.** The reconciliation the dbt roadmap's P1
  harness and SV2 do is written as `#(test)` named queries in `*.test.malloy` files, run by the
  test runner and reported in the check format: the testing design's **reconciliation** test kind,
  not a separate tool ([section 5](#5-every-import-ships-reconciliation-tests)).
- **Rule 3: one neutral model, many front ends.** Each front end parses its format into one
  neutral in-memory model; one mapping writes Malloy from it; one coverage report says what was
  exact, approximated or skipped ([section 2](#2-one-neutral-model-many-front-ends)).

## 2. One neutral model, many front ends

**The architecture** (from the dbt roadmap's [importer](dbt-roadmap.md#the-importer), unchanged):

- front ends parse a semantic document into a neutral in-memory model: sources, fields, keys,
  relationships, metrics with their filters, offsets and windows;
- one mapping from that model to Malloy text;
- one coverage report, listing every metric as exact, approximated or skipped, with the reason;
- pluggable reconciliation backends, which check the generated model's numbers against the source
  system's own engine. Under rule 2, a backend is a way of producing a test's expected value
  ([section 5](#5-every-import-ships-reconciliation-tests)), not a harness of its own.

**The front ends.**

| Front end | Reads | Reconciles against | Exports to | Where it is planned |
| --- | --- | --- | --- | --- |
| **MetricFlow** | `semantic_manifest.json` (dbt-core 1.12, dbt-oss 2.x); `manifest.json` for docs and tests, `catalog.json` for column types | `mf query`, run outside Publisher | not planned (dbt gets exposures, [S8](dbt-roadmap.md#the-open-source-primitives)) | [P2](dbt-roadmap.md#phases), first, because it is lossless |
| **Apache Ossie** (formerly OSI) | `osi_document.json`, 0.1.1 and 0.3, through a thin adapter each | whatever engine produced the document, if it has one | `osi_document.json` | [P2b](dbt-roadmap.md#phases) |
| **Snowflake semantic views** | the Ossie front end over `SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW`, plus a Snowflake profile filled from the document's `SNOWFLAKE` custom extension, or from `DESCRIBE SEMANTIC VIEW` / `GET_DDL` where the extension does not carry it | `SEMANTIC_VIEW(...)` queries on the same connection | `CREATE OR ALTER SEMANTIC VIEW`, or an Ossie document for `SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML` ([SV3](#7-export)) | [SV1–SV3](dbt-roadmap.md#the-snowflake-semantic-view-track) |
| **Databricks metric views** (new) | the metric view's own YAML, read with `DESCRIBE TABLE EXTENDED … AS JSON` | `SELECT … MEASURE(m) … GROUP BY` on the same connection | `CREATE OR REPLACE VIEW … WITH METRICS LANGUAGE YAML` | MV1–MV3 (name pending: Kyle), [below](#8-databricks-metric-views) |

**Which document a front end reads** follows one rule: read the upstream system's own definition
where it is documented and lossless, and read Ossie where the vendor's own Ossie output is the most
complete public form. That is why dbt reads `semantic_manifest.json` rather than dbt's Ossie output
(dbt's converter loses filtered and offset-derived metrics), why Snowflake goes through Ossie plus a
profile (the dbt roadmap's decision: no direct converter exists to build on, and the profile fills
what Snowflake's Ossie export drops), and why Databricks gets its own front end
([section 8](#8-databricks-metric-views)).

**Ossie, in detail** (moved here from the dbt roadmap, unchanged in substance):

- **Both versions:** Ossie 0.1.1, which dbt 1.12 and Snowflake emit today, and 0.3, through a thin
  adapter each into the neutral model. 0.3 support is pinned to a dev snapshot and labelled
  experimental until the spec stabilises.
- **Report what Ossie can't carry:** cumulative windows, offset-derived metrics, and filters left
  in MetricFlow names.
- **Not for dbt projects** while dbt's converter loses those semantics; for dbt,
  `semantic_manifest.json` stays the input.
- **Export:** Malloy → Ossie is lossy by design, since Ossie has no nesting, pipelines, givens or
  authorize: Ossie is the interchange floor, and the coverage report says what was dropped.
- **When to revisit:** once Ossie 0.3 stabilises, carries derived and cumulative metrics, and dbt
  emits it, Ossie could become the default dbt input.
- **Snowflake's Ossie functions** (Preview, checked 2026-12-11; this updates the dbt roadmap's
  account). [`SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW`](https://docs.snowflake.com/en/sql-reference/functions/system_read_ossie_yaml_from_semantic_view)
  replaces the deprecated `SYSTEM$READ_OSI_YAML_FROM_SEMANTIC_VIEW`. It writes 0.1.1 for a view
  created from native YAML or SQL, silently drops ASOF and RANGE relationships (Ossie has equi-joins
  only), and omits data types by design. Snowflake-only features (synonyms, `non_additive_dimensions`,
  verified queries, table-level metrics and filters) travel in a `SNOWFLAKE` custom extension at the
  model, dataset, field and metric levels, which the Snowflake profile may read in place of
  `DESCRIBE`. [`SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML`](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml)
  (Preview, 0.1.1 only) creates or replaces a semantic view from an Ossie document.

**The coverage report is check-format findings.** Every import and export reports in the
[check format](check-format.md): one finding per metric that is approximated or skipped (and, for
an export, per construct dropped), with `upstream: { tool, id }` naming the upstream object
(`{ "tool": "dbt", "id": "metric.jaffle_shop.food_revenue_pct" }`; whether a MetricFlow metric's tool
is `dbt`, as in the check format's example, or `metricflow` is [open item 12](#12-decided-and-open)), `why` saying what was lost and `fix`
where an edit can restore it. The dbt roadmap fixes `dbt-metric-approximated` and
`dbt-metric-skipped`. Whether the other front ends get their own prefixes or all share one neutral
family is open ([section 12](#12-decided-and-open), open item 3).

**Commands.** `malloy-pub dbt import` is fixed by the dbt roadmap's [names](dbt-roadmap.md#the-names).
The other front ends and the exports need names: a sketch is `malloy-pub import <front end>` and
`malloy-pub export <target>` (name pending: Kyle). Like `dbt import`, each also runs as an MCP and
skill path. No `/api/v1` route is proposed: [publisher-v1](publisher-v1.md) has no import or export
resource, and none is needed, since an import writes package files and an export writes upstream
DDL or documents, both of which a person reviews before they apply.

## 3. Every import emits contracts

**The rule, from [inputs](inputs.md).** A model depends on contracts, not on tables. Every table a
version reads is an input with a handle and a contract: declared when the author writes `::T`,
inferred by Publisher at publish otherwise. An importer is an author, so it declares: it knows the
upstream relation's columns and types (from `catalog.json`, `DESCRIBE`, the metric view's own
definition), and writing them down is the contract the upstream layer already implies.

**Two layouts exist today, and they must become one.**

- The [dbt roadmap](dbt-roadmap.md#the-importer) has `dbt import` write `bindings/` (one source per
  selected dbt node, carrying `#(dbt) unique_id`; P4 adds a declared shape per binding file) and
  `generated/` (the semantics), with `publisher.json` keys `dbt.bindings` and `dbt.generated`.
- The style proposed in review on #2447 puts every type a package reads on one connection in
  `contracts/<connection>.malloy`, types only, with no connection and no table, and has the model's
  own source read `conn.table('t')::T` as the injection point. Facts about upstream data (keys,
  nulls, recency) go on the contract as `#(test)` notes; facts about the logic go on the model;
  behaviour goes in `<model>.test.malloy` beside its model.

`bindings/` predates [inputs](inputs.md). Under inputs a binding is not a file: it is the runtime's
choice of relation for a handle, recorded in the binding record, and the word appears in no code.
What `bindings/` held is two things inputs already names: an **interface** (the type) and an
**injection point** (the source over it).

**Proposed: one layout for every importer** (a decision for Kyle, [open item 1](#12-decided-and-open);
every path below is name pending: Kyle). Until it is settled, the dbt roadmap's `bindings/` stands
as written there:

| Path | Holds | Written by | Edited by hand |
| --- | --- | --- | --- |
| `contracts/<connection>.malloy` | one `type:` per upstream relation read on that connection, named `<Relation>T`; upstream facts as `#(test)` notes on its fields, once that placement exists ([open item 11](#12-decided-and-open)) | the importer, merged with hand-written types in the same file | yes, outside the importer's marked block (below) |
| `generated/<front end>/<object>.malloy` | the injection-point source (`conn.table('<path>')::<Relation>T`, with the provider tag where there is one) extended with the imported dimensions, joins, measures and views | the importer | never; hand-written files import and extend it |
| `generated/<front end>/<object>.test.malloy` | the reconciliation tests for that object ([section 5](#5-every-import-ships-reconciliation-tests)) | the importer | never |
| `tests/expected/reconcile/…` | captured upstream answers, where a test needs a golden file | the capture step | never |

- **Why per connection, not per importer.** A dbt mart and a Snowflake semantic view can read the
  same table. One table gets one type, declared once, whichever front end found it first. The
  per-connection file also lines up with fixture names (`tests/fixtures/<set>/<connection>.<handle>.csv`)
  and cannot collide with the `contracts.malloy` that inputs generates per version, which lives
  with the version, not in the package. Inputs' own example ([§1](inputs.md#1-the-rule-and-its-terms))
  shows `contracts/orders.malloy`, a file per type; whichever layout is chosen, inputs' example is
  updated to match it.
- **Naming** (name pending: Kyle). `<Relation>T` is the relation's name in PascalCase (`orders` → `OrdersT`), as in
  inputs and the #2447 proposal; the dbt roadmap's `orders_shape` spelling goes. Two relations
  with one name in different schemas of one connection prefix the schema (`StagingOrdersT`,
  `MartsOrdersT`); a collision that still remains is the existing `dbt-name-collision` (or its
  neutral counterpart, open item 3), and the import stops (exit 2).
- **The importer's block.** An importer owns a marked region of a contracts file (a comment pair
  naming the front end and the upstream document's hash; spelling name pending: Kyle), so a
  re-import rewrites only its own types. A hand-written type for a relation the importer also
  reads is a finding, not an overwrite.
- **The provider tag.** Only a front end whose upstream also produces the relation has a provider:
  dbt, with `#(dbt) unique_id` on the injection-point source, never on the type
  ([inputs §3](inputs.md#providers)). A Snowflake semantic view, a Databricks metric view or an
  Ossie document describes tables something else built, so their sources are plain relations with
  no tag, resolved by the environment binding or the runtime default.
- **What becomes of the dbt keys.** `dbt.bindings` goes, and `dbt.generated` keeps its default
  under the new layout (`generated`, with `generated/dbt/` beneath it). Both are unreleased, so
  this is a rename on paper.

A worked example over jaffle-shop:

```malloy
// contracts/shop.malloy (sketch). Types only: no connection, no table.
##! experimental.virtual_source
type: OrdersT is {
  #(test) unique
  order_id :: string,
  customer_id :: string,
  order_total :: number,
  ordered_at :: timestamp
}
```

```malloy
// generated/dbt/orders.malloy (sketch): written by `malloy-pub dbt import`, never edited
##! experimental.virtual_source
import "../../contracts/shop.malloy"

#(doc) One row per order, from the jaffle-shop orders mart
#(dbt) unique_id="model.jaffle_shop.orders"
source: orders is shop.table('main.orders')::OrdersT extend {
  primary_key: order_id
  measure: order_total_sum is order_total.sum()
}
```

When inputs' literal virtual form lands (testing T3), the injection point of a dbt import becomes
`shop.virtual('model.jaffle_shop.orders')::OrdersT` and nothing else in the files changes. The
#2447 review sketched `shop.virtual('orders')`, "with the same handle"; inputs fixes the handle of a
literal `virtual()` read of a dbt node as its `unique_id` ([inputs §3](inputs.md#providers)), so for
dbt the handle changes from the table path to the `unique_id` at that step, and the generated file
is the only text that changes. For a Snowflake, Databricks or Ossie import there is no such step:
`conn.table('<path>')::T` is final, because inputs has no `virtual()` spelling for a plain table
read ([inputs §2](inputs.md#2-contracts)).

**The experimental flag, now or at P4.** `conn.table()::T` needs `##! experimental.virtual_source`
in the file that declares it, and the flag does not cross an import, so hand-written files that
import a generated source need no flag. The dbt roadmap keeps P2's bindings plain `conn.table()`
sources, so that only P4 depends on the flag (its [risks](dbt-roadmap.md#risks)). Rule 1 asks for
declared contracts from the first import. Both are defensible; it is [open item 2](#12-decided-and-open).
Either way, under inputs every `conn.table()` read has a contract: an undeclared one is inferred at
publish, so a P2 import without `::T` still loads strictly and refuses on drift. What declaring
adds is a contract in the package's own text, checked offline against the upstream declaration
(`malloy-pub dbt check`), and fixtures checked against a type.

**`#(test)` on a type's fields is not a placement yet.** The #2447 style puts upstream facts on the
contract, relying on the compiler carrying a type field's notes onto the source's column; the
testing design ([D2](testing-design.md#decided)) attaches `#(test)` to a source, a named query, a
dimension and a measure only. Until a type field is a placement, an importer writes upstream tests
(a dbt `unique` or `not_null`, a primary key, a Snowflake or Databricks key) as `#(test)` notes on
the generated source, or not at all: [open item 11](#12-decided-and-open).

**`table()::T` does not hide what the type omits.** The compiler marks the table columns a type
leaves out `internal`, so the source's own definitions can still read them. An importer lists every
column the upstream model reads, so this matters only for hand edits; the #2447 review flags it for
a check or a review rule until inputs' publish rule exists.

## 4. Binding, freshness and drift

**Binding.** An imported source's handle resolves by [inputs' order](inputs.md#the-resolution-order),
and an importer changes nothing in it: a test fixture in a test run, then the package's own provider
(`#(dbt)` for a dbt import), then an environment binding, then the runtime default (the handle read
as a table path). So a dev environment can bind an imported `orders` to a sample, and a test can
bind it to fixture rows, with the generated files unchanged.

**Freshness: a dbt run is the package-provider case.** Publisher never runs dbt
([ground rules](dbt-roadmap.md#ground-rules)); a dbt run, wherever it happened, signals Publisher
through the `table-changes` core ([S6](dbt-roadmap.md#the-open-source-primitives)), the one
implementation of inputs' [new data arrived](inputs.md#6-drift-and-recovery) event. A semantic view
or a metric view is not a pipeline and emits no such signal; its base tables change whenever
whatever builds them runs, and the binding check and stored-table freshness cover them as they
cover any plain relation ([inputs §4](inputs.md#4-the-binding-check),
[§5](inputs.md#5-serving-and-refusal)). Whoever runs that pipeline can call `table-changes` too.

**Two kinds of drift, two code families.** They differ in what changed:

| What changed | Caught by | Reports |
| --- | --- | --- |
| an upstream **table** no longer matches its contract (a column dropped, retyped) | the binding check at load, re-check or query time ([inputs §4](inputs.md#4-the-binding-check)) | the shared `load-*` codes, with `detail.provider` naming the provider that resolved the handle (`dbt`, an environment binding or the runtime default); the source is refused whole, the rest serves |
| the upstream **semantic definition** changed since import (a metric redefined, a dimension added, a column the manifest declares changed) | a re-import diff: `malloy-pub check` regenerates in memory and compares with the committed files | `dbt-generated-stale` and the `dbt-column-*` drift codes for dbt; for the other front ends, the neutral family or its own prefix (open item 3). An `error` in a check, a `warn` at serve time, never blocking serving on its own ([check format](check-format.md#codes)) |

The second kind needs the upstream definition. dbt's is in the manifest, offline. A Snowflake
semantic view's (`GET_DDL`) and a Databricks metric view's (`DESCRIBE TABLE EXTENDED … AS JSON`)
are in the warehouse, so their re-import diff needs the connection, as `publisher --check` already
does. The importer records the upstream definition's hash in its block of the contracts file and in
each generated file's header, so a check can say "stale" before it says what changed.

## 5. Every import ships reconciliation tests

**The rule.** The importer writes, beside each generated object, a `<object>.test.malloy` file of
reconciliation tests: named queries that compute an imported measure in Malloy, each tagged with
`#(test)` and an expectation that is the upstream engine's answer to the same question. The test
runner runs them, and they report like every other test: `test-failed` in the
[check format](check-format.md), with `upstream: { tool, id }` naming the upstream metric. On data,
a failure reports counts per diff class (rows only in Malloy's answer, rows only in the upstream's,
rows whose cells differ) and the query that reproduces it, never the rows themselves, since a
result carries no row values ([testing 3.7](testing-design.md#37-where-results-go)); the full keyed
diff is shown only on a fixture run or a local run, to the caller who started it. The P1
harness's `reconcile/` directory and SV2's backend become those tests and the step that captures
their expected values. There is no separate reconcile tool.

**What is generated.** For each imported metric: one test at the total (no grouping), and one per
metric and each dimension of the upstream object it belongs to, at the upstream's default time
grain. How many combinations a large model gets before the generator stops, and how it reports the
ones it left out, is open ([open item 5](#12-decided-and-open)). Every metric the coverage report
marks approximated gets its tests too: an approximation that reconciles on the example data is
still worth knowing about, and one that does not is the finding that matters.

**Where the expected value comes from.** The testing design's expectations are literal rows
(`expect.rows`) or a reviewed golden file (`expect.file`). Upstream engines split into two kinds:

- **An engine Publisher may not run: MetricFlow.** Publisher never runs dbt, and `mf query` is dbt
  tooling. The expected value is captured outside Publisher (by the CLI, in the developer's
  environment or CI, where dbt already runs) into a golden file the test names with `expect.file`.
  This needs nothing new from the runner.
- **An engine that is a query on the same connection: Snowflake `SEMANTIC_VIEW(...)`, Databricks
  `MEASURE()`.** The expected value is a SQL statement the runner sends on the source's own
  connection, in the same run, so both sides read the same data. This needs one new expectation
  key (sketched below as `expect.sql=`, name pending: Kyle). Raw SQL passes through none of
  Publisher's gates, so a caller's identity cannot shape it as it shapes the Malloy side:
  `expect.sql=` requires `run_as="system"`, and is `test-invalid` with `run_as="caller"`. A system
  test is run through the data-management bypass, which MCP does not accept
  ([testing D6](testing-design.md#decided)), so `run_tests` over MCP reports a reconciliation test on
  a gated source as `test-not-run` (no bypass), as the #2447 runner does for every system test on a
  gated source; it runs through `test-runs` behind the gateway.

```malloy
// generated/dbt/orders.test.malloy (sketch): written by `malloy-pub dbt import`
import "orders.malloy"

// MetricFlow: the expected rows were captured by `mf query` outside Publisher
#|(test) on="data" expect.file="tests/expected/reconcile/dbt/order_total_by_month.csv"
  description="order_total by month matches MetricFlow's order_total by metric_time__month"
|#
query: reconcile_order_total_by_month is orders -> {
  group_by: metric_time__month is ordered_at.month
  aggregate: order_total_sum
}
```

```malloy
// generated/snowflake/orders.test.malloy (sketch): the expectation is a query on the same connection.
// generated/snowflake/orders.malloy, imported from the semantic view `tpch_analysis`, defines
// `dimension: order_month` and `measure: total_revenue` on `orders`.
import "orders.malloy"

#|(test) on="data" run_as="system"
  expect.sql="SELECT order_month AS \"order_month\", total_revenue AS \"total_revenue\" FROM SEMANTIC_VIEW(tpch_analysis DIMENSIONS orders.order_month METRICS orders.total_revenue)"
|#
query: reconcile_total_revenue_by_month is orders -> {
  group_by: order_month
  aggregate: total_revenue
}
```

`SEMANTIC_VIEW(...)` names its output columns by the unqualified dimension and metric names, which
Snowflake folds to upper case (`ORDER_MONTH`) unless they are quoted
([the clause](https://docs.snowflake.com/en/sql-reference/constructs/semantic_view)). So the
capture step and the generated SQL alias each upstream column, quoted, to the Malloy query's output
name (and `order_total` becomes `order_total_sum` where the import renamed a metric that collides
with its column), so rows compare by name with no mapping key. How a quote is escaped inside a tag
string is part of the key's design.

**What the testing framework needs to support this.** Against the [testing design](testing-design.md):

| Need | Status in the testing design |
| --- | --- |
| A named query with `#(test)`, `on="data"`, `tolerance.*`, `description`, `run_as` | designed (T1, T2) |
| Golden files, reviewed in the pull request, `--update` writing `.new` files, refused in CI | designed (T1b) |
| A keyed diff (rows on one side only, and the cells that differ) | designed (T1b's key-aligned row diffs; T7) for fixture and local runs. **On data, not designed:** counts per diff class plus the reproducing query, with no row values, as above |
| **`#(test)` on a type's fields** (upstream facts on the contract, in the #2447 style) | **not designed.** [D2](testing-design.md#decided) attaches `#(test)` to a source, a named query, a dimension and a measure only. [Open item 11](#12-decided-and-open) |
| A finding that names the upstream metric | the check format's `upstream` field exists; the runner must fill it, from a test key or from the generated file's header (not designed) |
| **An expected value from SQL on the source's connection** (`expect.sql=`, name pending: Kyle) | **not designed.** It requires `run_as="system"` (`test-invalid` with `caller`), since raw SQL passes no gate; on a fixture run, which cannot evaluate it (there is no semantic view in DuckDB), the test is `test-not-run`, naming the reason; and it carries the same rule as every data test: no row values in a result record or a warning |
| **An expected file supplied per run, not committed**, for MetricFlow over data that moves | **not designed.** A committed golden is right over a pinned dataset (the jaffle-shop example's seeds); against a production warehouse the golden is stale the next day. Options in [open item 4](#12-decided-and-open) |
| **Both sides at one snapshot** | **not designed.** Two queries in one run can straddle a load. Where the warehouse offers a snapshot (Snowflake time travel, a Delta version) the runner can pin both; elsewhere a mismatch is re-run once before it is reported. Open item 6 |
| A tolerance default suited to cross-engine sums | the `tolerance.*` keys exist; a default for reconciliation (floating-point sums differ by engine and plan) is not set |

T7 in the testing design ("stored-equals-live, rollup against base, MetricFlow reconciliation")
becomes the phase that delivers the rows above marked not designed.

**What reconciliation does not prove.** It proves the mapping on the data it ran over. A fixture
run cannot reconcile against an engine that lives in the warehouse, so reconciliation is always
`on="data"`; the generated model's unit tests on fixtures are separate, and the import does not
write them.

## 6. Adding what they lack, and materialization as the payoff

Once imported, a source is an ordinary Malloy source. Whatever attaches to a **source or a query**
applies with no upstream change, in hand-written files that import and extend the generated
sources, never in `generated/`, so a re-import never touches them: nesting and pipelines;
`index.malloy` curation; `#(authorize)` and `#(access_filter)` on an extending entry point (gates
follow the extend chain); `#(carries)`; one [access record](access-record.md) per query;
`get_context` grounding and MCP; reports and data apps; a new `-> { group_by … }` source with
`#(materialize)`.

**What does not work yet: annotating an imported field.** A `#(rollup)` on an imported measure, a
`#(classification)` on an imported dimension, or a `#(doc)` that overrides an imported one all
attach to a field that lives in `generated/`. The importer never edits that by hand and never
writes those annotations, and a hand-written `extend` cannot re-annotate a field it inherits:
redefining it fails with "Cannot redefine". Until [open item 10](#12-decided-and-open) settles a
mechanism, an imported field carries only the annotations the importer writes (`#(doc)` from
upstream descriptions). Everything below on rollups and classification holds once it is settled.

**Materialization is the payoff.** An imported measure is a Malloy measure, so once open item 10
gives it a way to carry `#(rollup)`, queries route to stored tables with the
[path report](materialization.md#which-table-answered-a-query-the-path-report) naming the table that
answered:

- **`#(rollup) grain=[…]` on an imported measure** stores it at a coarse grain. The
  [additivity rules](preaggregation.md#only-measures-whose-partials-can-be-merged) apply unchanged:
  sums, counts, min, max, filtered forms and arithmetic over them store; `avg`, a distinct count
  whose field is not in the grain, and the like fail with `rollup-not-mergeable`. An upstream
  `AVG` metric therefore imports as a measure that cannot be rolled up as written; rewriting it as
  a ratio of a sum and a count makes it mergeable and is the author's choice, never the importer's.
- **`#(materialize)` works today** on a hand-written source over an imported one, a
  `-> { group_by … }` mart, since that annotation sits on a source the author owns.
- **Offset, cumulative and window metrics import as views**, not measures (the dbt roadmap's
  mapping), so they are not rollup candidates. A persisted named query over the view, written by
  hand, stores them.
- **The importer never writes a materialization annotation on its own initiative.** What to store
  is a cost decision. It may *suggest* one: where the upstream declares its own pre-aggregation (a
  Databricks metric view's `materialization` block with `type: aggregated`), the coverage report
  lists the matching `#(rollup) grain=[…]` as a `fix` with `requiresConfirmation: false`. Where
  that fix is applied depends on open item 10.
- **Stored answers stay honest.** A stored table answers only when Publisher can show it matches
  live ([stored answers you can trust](dbt-roadmap.md#stored-answers-you-can-trust)), and the
  reconciliation tests above run against whatever answers a query, stored or live. A stored
  table's own build gate (testing D8) can include them.

## 7. Export

**Lossy by design.** An export writes what the target can say and reports the rest. Every export
produces a coverage report in the check format: one finding per construct dropped or approximated,
naming the Malloy object (`file`, `line`, `subject`) and why the target cannot carry it. A clean
export with dropped constructs exits `0` with warnings; `--fail-on-warnings` makes CI strict.

**What never travels: access controls.** Givens used as access inputs, `#(authorize)`,
`#(access_filter)`, `#(classification)` and `#(carries)` are not exported to any target, and the
coverage report lists each one the exported objects carry, as a dropped construct. The target's
consumers reach the target's data directly, not through Publisher's gateway, so a translated gate
would be a promise Publisher cannot keep. The export docs for each target say so and recommend the
target's own controls:

| Target | Recommend |
| --- | --- |
| Snowflake semantic views | row access policies and masking policies on the base tables |
| Databricks metric views | Unity Catalog row filters and column masks on the base tables, and grants on the metric view. Note that Databricks cannot materialize a metric view whose source tables use row filters, column masks or ABAC policies ([materialization requirements](https://docs.databricks.com/aws/en/uc-semantics/metric-views/materialization)) |
| Ossie | Ossie carries no access semantics; whatever system loads the document owns them |

A given that is only a parameter (a fiscal-year start, a currency) is not an access control, and
could map to a target's parameters (Databricks metric views have `parameters`). Whether an export
carries those, and how it tells a parameter from an access input when a given is used in both
roles, is [open item 8](#12-decided-and-open); until it is decided, an export drops every given.

**One direction per object.** An object is imported (the upstream is the source of truth, and
`generated/` is rewritten on re-import) or exported (the Malloy file is the source of truth, and
the upstream object is rewritten on export), never both. An export of a source that lives under
`generated/` is refused, naming the upstream object it came from, because the round trip would
overwrite the upstream definition with its own lossy translation.

**Per target:**

- **Ossie** (P2b): Malloy → `osi_document.json`. Ossie has no nesting, pipelines, givens or
  authorize.
- **Snowflake** (SV3): author, govern and test the model in Malloy, and distribute it to the tools
  that read semantic views. Two ways to write it, to choose in SV3's design: (a) Malloy →
  `CREATE OR ALTER SEMANTIC VIEW` DDL, which can say everything a semantic view holds; (b) Malloy →
  an Ossie 0.1.1 document applied with
  [`SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML`](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml)
  (Preview), which reuses the Ossie export and its coverage report but carries only what Ossie
  0.1.1 does (no ASOF or RANGE relationships), plus whatever Snowflake reads from a `SNOWFLAKE`
  custom extension, which its page does not document.
- **Databricks** (MV3, [below](#8-databricks-metric-views)): Malloy → `CREATE OR REPLACE VIEW …
  WITH METRICS LANGUAGE YAML`.
- **MetricFlow**: no export is planned. dbt gets exposures write-back
  ([S8](dbt-roadmap.md#the-open-source-primitives)) and eject to a dbt model (S12) instead.

An export's output is DDL or a document for a person to review and apply. Publisher does not run
the DDL.

## 8. Databricks metric views

Checked against Databricks' documentation on 2026-12-11. Re-verify with each runtime release, like
the dbt toolchain pins.

**What they are.** A metric view is a Unity Catalog view defined in YAML, created with
`CREATE OR REPLACE VIEW <name> WITH METRICS LANGUAGE YAML AS $$ … $$`
([create](https://docs.databricks.com/aws/en/uc-semantics/metric-views/create)). The YAML spec is
versioned apart from the runtime: 0.1 was the first release, and 1.1 adds agent metadata, join
cardinality, window `offset` and inclusive or exclusive ranges. The runtime floors
([feature availability](https://learn.microsoft.com/en-us/azure/databricks/uc-semantics/metric-views/feature-availability)):
creating a metric view needs Databricks Runtime 16.4; snowflake-schema joins and agent metadata
17.3; one-to-many joins, window `offset` and inclusive or exclusive ranges 18.1; level-of-detail
`partition` measures and numeric `offset` and `range` 19. A SQL warehouse is kept on the latest
version. MV3's floor is 18.1 for what an export writes (`join_many` becomes a `one_to_many` join),
and 17.3 for an export with no `join_many` and no window measures.
From the [YAML reference](https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference):

- **`source`**: a three-part table name, a SQL query, or another metric view.
- **`filter`**: a SQL boolean applied to every query.
- **`joins`**: each with `name`, `source`, `on` or `using`, an optional `cardinality`
  (`many_to_one` by default, or `one_to_many`), nested `joins` for snowflake schemas, and
  `rely.at_most_one_match`, a fan-out hint that is not validated.
- **`fields`** (`dimensions` is a synonym): `name`, a scalar SQL `expr`, and the 1.1 metadata
  `comment`, `display_name`, `format`, `synonyms`.
- **`measures`**: an aggregate SQL `expr`; a filtered aggregate is written with `FILTER (WHERE …)`;
  a measure may reference an earlier measure with `MEASURE()`. A `window` block makes a window
  measure: `order`, `range` (`current`, `cumulative`, `trailing <n> <unit>`, `leading <n> <unit>`,
  `all`), `semiadditive` (`first` or `last`) and `offset` (period over period). A `partition`
  block sets a level of detail (`include` with an `outer_aggregate`, or `exclude`).
- **`parameters`**: a parameterized metric view is called as a table-valued function.
- **`materialization`**: a `schedule`, `mode: relaxed`, and `materialized_views`, each `aggregated`
  (naming `dimensions`, `measures`, or both) or `unaggregated`.

**How they are queried.** Every measure is wrapped in `MEASURE()` (or `agg`, on 18.1 and later) and
grouped by fields; `SELECT *` is not allowed ([query](https://docs.databricks.com/aws/en/uc-semantics/metric-views/query)). A
metric view can sit in a CTE or a subquery, and query-time joins to other tables are in Beta, with
limits: no measure in a join condition, no metric view with a `one_to_many` YAML join as an input,
and joined queries bypass materializations
([query-time joins](https://docs.databricks.com/aws/en/uc-semantics/metric-views/user-joins)).
`DESCRIBE TABLE EXTENDED <name> AS JSON` returns the full YAML definition.

**Ossie.** Databricks has an `export_to_ossie(TABLE(<metric view>))` function, off unless
`spark.databricks.sql.metricView.exportToOssie.enabled` is set; it converts version 1.1 only, and
fails with `NOT_REPRESENTABLE_IN_OSSIE` for a metric view Ossie cannot express
([error class](https://docs.databricks.com/gcp/en/error-messages/export-to-ossie-error-class)). The
page does not say which Ossie version it writes. No Databricks page found describes importing an
Ossie document into a metric view.

**Decision (proposed): a front end of its own, not through Ossie** ([open item 7](#12-decided-and-open)).
The rule in [section 2](#2-one-neutral-model-many-front-ends) decides it: the metric view's own
YAML is documented, versioned and returned whole by `DESCRIBE`, while the Ossie path is behind a
configuration flag, converts 1.1 only, refuses what it cannot express, and Ossie cannot carry the
window measures (cumulative, offset) that a metric view most often adds. Reading the YAML is the
same choice the dbt roadmap made for `semantic_manifest.json`. The Ossie front end still reads an
`export_to_ossie` document, so a team that has one loses nothing; it is the fallback, not the path.

**The mapping into the neutral model** (to verify in MV1 against a real workspace):

| Metric view | Malloy | Coverage |
| --- | --- | --- |
| `source` as a table | `conn.table('<cat.schema.table>')::<Relation>T` | exact |
| `source` as a SQL query | `conn.sql("…")`, with a whole-output contract ([inputs §2](inputs.md#2-contracts)) | exact; the contract widens |
| `source` as another metric view | that metric view imported first, and this one extending it | exact, if the upstream one imports |
| `filter` | a `where:` on the source | exact |
| `joins`, `many_to_one` | `join_one: … on …` (`using` becomes an equality on the named columns) | exact |
| `joins`, `one_to_many` | `join_many: … on …` | exact; Malloy's aggregates do not fan out |
| nested `joins` | the joined source's own `join_one` | exact |
| `rely.at_most_one_match` | nothing: Malloy does not need the hint | dropped, reported as a note |
| `fields` | dimensions, each SQL `expr` translated to Malloy | exact where the expression translates; otherwise the field is skipped with the expression quoted, or written as a raw SQL expression, which widens the contract to the table's columns ([inputs §2](inputs.md#2-contracts)). Which, is [open item 9](#12-decided-and-open) |
| `measures`, plain aggregates | measures | exact where the aggregate translates |
| `FILTER (WHERE …)` | `measure { where: … }` | exact |
| `MEASURE(<other>)` in an `expr` | a reference to the other measure | exact |
| window measures, `cumulative` or `trailing`/`leading` | a view with `calculate:` over the `order` field | approximated: a view, not a reusable measure (as for MetricFlow's cumulative metrics) |
| window measures with `offset` | a view with `calculate: lag(…)` | approximated, as above |
| window measures with `semiadditive` | a view picking the first or last value per group | approximated; to verify |
| `partition` (level of detail) | `exclude()` or `all()` for `exclude`; `include` with an `outer_aggregate` has no one-measure form | `exclude`: approximated, to verify; `include`: skipped, with a reason |
| `parameters` | givens, declared plain (never `#(secure)`); the generated file then carries `##! experimental.givens` ([open item 13](#12-decided-and-open)) | exact for the value; the import says it made a given, and nothing about access |
| `comment` | `#(doc)` | exact |
| `display_name`, `synonyms` | folded into the `#(doc)` text | approximated: Malloy has no field for either today |
| `format` | dropped | reported |
| `materialization` | not imported; the coverage report suggests a `#(rollup)` per `aggregated` entry ([section 6](#6-adding-what-they-lack-and-materialization-as-the-payoff)) | suggested only |

**The track.**

| Step | What | Viable? |
| --- | --- | --- |
| MV1 | **Import** a metric view → Malloy, through its own front end into the neutral model | yes. `DESCRIBE TABLE EXTENDED … AS JSON` gives the definition; whether it needs only `SELECT` on the view is to verify |
| MV2 | **Reconcile**: a reconciliation test per measure and field, whose expected value is `SELECT <field>, MEASURE(<m>) AS <m> FROM <view> GROUP BY ALL` on the same connection (`expect.sql=`, name pending: Kyle) | yes, with one caveat: a metric view with `materialization` may answer the expected side from its materialized view, which can be older than the base tables Malloy reads. Whether a query can be forced to read live is not documented; to verify in MV2 |
| MV3 | **Export** Malloy → `CREATE OR REPLACE VIEW … WITH METRICS LANGUAGE YAML` (version 1.1) | yes, for a star or snowflake source with `join_one`/`join_many`, plain and filtered measures and dimensions whose expressions translate to Databricks SQL. Nesting, pipelines, views, and every access control are dropped and reported. A view that is a running total or a period-over-period comparison could export as a window measure; whether to try is part of MV3's design |
| — | **Query through a metric view** from Malloy | **not viable** as a general path. Malloy writes its own aggregates and joins; a metric view requires every measure in `MEASURE()`, and its query-time joins are Beta and limited. A `conn.sql()` source over a fixed-grain `MEASURE()` query works, but it is a table at one grain, not a semantic source: its measures do not re-aggregate. A docs recipe at most |

**Example and CI.** It needs a Databricks workspace, like the Snowflake example needs an account,
so its CI is an opt-in job that runs only when credentials are configured. A sample-data metric
view over `samples.tpch` (the one the Databricks tutorial builds) is the candidate.

## 9. What does not work

- **Querying through a semantic view or a metric view.** A semantic view queried by name
  (`SELECT … FROM <view>`, metrics wrapped in `AGG()`) allows no joins, window calls or `QUALIFY`
  ([querying](https://docs.snowflake.com/en/user-guide/views-semantic/querying)), and Malloy would
  not write `AGG()`. The `SEMANTIC_VIEW(...)` clause can sit in a join or a CTE
  ([the clause](https://docs.snowflake.com/en/sql-reference/constructs/semantic_view)), but it
  returns one fixed grain, like a metric view's `MEASURE()` query ([section 8](#8-databricks-metric-views)):
  a table, not a semantic source whose measures re-aggregate. Import the definition instead.
- **Ossie's gaps:** [section 2](#2-one-neutral-model-many-front-ends) and
  [section 8](#8-databricks-metric-views).
- **Round trips.** An imported object is never exported back to its own upstream
  ([section 7](#7-export)).
- **Access controls in either direction.** An import brings no access rules (a Snowflake row access
  policy or a Unity Catalog row filter stays in the warehouse, where it still applies to what
  Publisher reads with its own credential); an export carries none out.
- **Fixture runs of reconciliation.** The upstream engine lives in the warehouse, or in dbt tooling
  Publisher does not run, so reconciliation is `on="data"` only.

## 10. Governance and security

Publisher is a microservice that authenticates no one: its access controls hold only behind the
gateway that authenticates users, sets the givens from the verified identity, and is the only way
to reach Publisher ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
For interop that means:

- **An import adds governance only on Publisher's path.** A source imported from a semantic view
  and gated with `#(access_filter)` is gated for callers that come through the gateway. The same
  data, read through the semantic view in Snowflake or the metric view in Databricks, is governed
  only by the warehouse's own controls. The import docs say so, and recommend keeping those.
- **Publisher reads upstream tables with its own connection's credential.** Warehouse row policies
  apply to that credential, not to the caller. A gate in the model narrows rows further for the
  caller; it never widens what the credential can read.
- **Reading a definition needs only metadata access** (`DESCRIBE`, `GET_DDL`, a manifest file).
  The reconciliation tests read data, run as `run_as="system"` by default; `test-runs` is among the
  requests a gateway must restrict ([testing D6](testing-design.md#decided)). A reconciliation
  result, like every test result, carries counts and the test's name, never row values.
- **An export is a document a person applies.** Publisher never runs DDL against the target, and
  never needs the target's write credential.

## 11. Phases

Phases with dependencies only. The dbt roadmap's numbering stands: this page links to P0–P5 and
SV1–SV3 rather than renumbering them, because those labels are already cited across the roadmap,
inputs and the testing design. Databricks gets a parallel track, MV1–MV3 (name pending: Kyle).
Inputs' work items are
I1–I15 and the testing design's T1–T10.

| Step | What | Depends on |
| --- | --- | --- |
| [P1](dbt-roadmap.md#phases) | the jaffle-shop example by hand; its reconciliation written as `#(test)` named queries with captured goldens, run by the runner | testing T1, T1b, T2 (data runs); the decision on open item 4 |
| [P2](dbt-roadmap.md#phases) | the importer, MetricFlow front end, the neutral model, the mapping, the coverage report; writes the layout in section 3 (declared types from the first import, if open item 2 says so) and the reconciliation tests in section 5 | P1; open items 1, 2 and 10 decided; inputs I3, I4 for the inferred contract beside a declared one |
| [P2b](dbt-roadmap.md#phases) | the Ossie front end (0.1.1, then 0.3) and the Ossie export | P2 |
| [SV1](dbt-roadmap.md#the-snowflake-semantic-view-track) | Snowflake import: Ossie front end plus the Snowflake profile | P2b |
| [SV2](dbt-roadmap.md#the-snowflake-semantic-view-track) | Snowflake reconciliation tests, expected values from `SEMANTIC_VIEW(...)` | SV1; testing T7 with `expect.sql=` (name pending: Kyle) |
| MV1 | Databricks import, its own front end | P2 (the neutral model and mapping); open item 7 |
| MV2 | Databricks reconciliation tests, expected values from `MEASURE()` queries | MV1; testing T7 with `expect.sql=` |
| [P4](dbt-roadmap.md#phases) | drift with column pins: `dbt check` as a regenerate-and-diff gate; the re-import diff for the other front ends | P2, and P2b and MV1 for the re-import diff of their front ends; inputs I6 (the binding check) for the `load-*` side |
| [SV3](dbt-roadmap.md#the-snowflake-semantic-view-track) | Snowflake export | SV2 (the mapping proven before export ships); open item 8 |
| MV3 | Databricks export | MV2; open item 8 |
| testing T7 | reconciliation as a test kind: keyed diff, `expect.sql=`, a per-run expected file, one snapshot for both sides, a reconciliation tolerance default | testing T2; open items 4 and 6 |

The critical path for the first import stays the dbt roadmap's, P0 → P1 → P2 → P5, with testing T1
and T2 now on it, because P1's harness is written as tests. The warehouse tracks follow P2b (SV) or
P2 (MV), and each export follows its own reconciliation step.

## 12. Decided, and open

Decided (carried from the dbt roadmap and inputs, or by this page's three rules):

1. **One neutral model, one mapping, one coverage report, many front ends**
   ([section 2](#2-one-neutral-model-many-front-ends)).
2. **dbt reads `semantic_manifest.json`, not Ossie,** while dbt's converter loses filtered and
   offset metrics; **Snowflake goes through Ossie plus a profile.**
3. **Every imported relation is an input with a contract** under inputs' rule, resolved by inputs'
   order. Whether that ends the dbt roadmap's `bindings/` directory is proposed, pending open
   item 1.
4. **Every import ships reconciliation tests,** written as `#(test)` named queries and run by the
   test runner, reported in the check format. No separate reconcile tool.
5. **Export is lossy and reports what it drops.** Access controls never travel; the docs recommend
   the target's own controls.
6. **Querying through a semantic view or a metric view is not a supported path.**
7. **Publisher never runs dbt, and never runs export DDL.**
8. **The importer never writes a materialization annotation on its own initiative;** it may
   suggest one as a `fix`, applied as open item 10 decides.

Open, each with options and a recommendation:

1. **One layout for imported contracts and sources.** (a) Keep the dbt roadmap's `bindings/` plus
   `generated/`. (b) `contracts/<connection>.malloy` for types only, named `<Relation>T`, with the
   injection-point source at the top of each `generated/<front end>/<object>.malloy`, and
   `dbt.bindings` removed. (c) `contracts/<connection>.malloy` holding both the types and the
   injection-point sources, with `generated/` holding only semantics. **Recommend (b):** it is the
   #2447 style (contracts carry no connection and no table), keeps one type per table across front
   ends, lines up with fixture names, and leaves the injection point where inputs puts it, on the
   source the model reads. (c) would put a connection in the contracts file, which the style rules
   out. (d) A hand-written `contracts/<connection>.malloy` beside an importer-owned
   `contracts/<connection>.<front end>.malloy` that is never edited by hand, in place of a marked
   block inside one file: simpler to regenerate and to review, at the cost of two files per
   connection and a rule that one relation's type lives in only one of them. (b) and (d) differ
   only in how the importer's types sit beside hand-written ones; (d) is the better fallback if a
   marked block proves fragile. Whichever is chosen, [inputs §1](inputs.md#1-the-rule-and-its-terms)'s
   example (`contracts/orders.malloy`, a file per type) is updated to match. **For Kyle.**
2. **Declared contracts from the first import, or from P4.** (a) P2 writes `conn.table()::T` from
   the start, with `##! experimental.virtual_source` in generated files. (b) P2 writes plain
   `conn.table()` and relies on inputs' inferred contract; P4 adds the types. **Recommend (a):** it
   is rule 1, the flag does not cross an import so hand-written files stay flag-free, and the
   offline `dbt check` and fixture checks need the type. The cost is the roadmap's risk: generated
   files behind an experimental flag, mitigated by pinning Malloy in the example.
3. **Coverage and drift codes for front ends other than dbt.** (a) A prefix per front end
   (`ossie-*`, `snowflake-*`, `databricks-*`, each name pending: Kyle). (b) One neutral family for
   every front end (`import-metric-approximated`, `import-metric-skipped`,
   `import-generated-stale`, name pending: Kyle), with `upstream.tool` saying which, and the dbt
   names kept as they are for dbt-only checks (the manifest drift codes, which compare against
   dbt's own declaration). **Recommend (b):** the mapping is shared, so its findings should be;
   nothing in the dbt family has shipped, so `dbt-metric-*` and `dbt-generated-stale` can fold into
   it at no cost.
4. **Where a MetricFlow expected value lives.** (a) Committed golden files, reviewed in the pull
   request, valid only over pinned data. (b) An expected directory the harness supplies per run,
   not committed (a runner flag, name pending: Kyle). (c) Both: (a) for the example and fixtures
   of record, (b) for production projects. **Recommend (c).**
5. **How many reconciliation tests an import writes.** (a) Every metric at the total and by every
   dimension. (b) Every metric at the total and by its time grain, plus a capped sample of
   dimensions, with the rest listed as a finding. **Recommend (b)** for large models, (a) when the
   model is under the cap; the cap's form is part of T7.
6. **One snapshot for both sides of a reconciliation.** (a) Pin both queries to a warehouse
   snapshot where one exists, and otherwise re-run a mismatch once before reporting. (b) Never
   pin; report a mismatch with the run's `dataAsOf`. **Recommend (a).**
7. **Databricks metric views: their own front end, or through Ossie.** (a) Their own, reading the
   YAML from `DESCRIBE TABLE EXTENDED … AS JSON`. (b) Ossie only, through `export_to_ossie`.
   **Recommend (a)**, with (b) working anyway through the Ossie front end
   ([section 8](#8-databricks-metric-views)).
8. **Whether an export carries plain parameters.** (a) Drop every given. (b) Export a given as a
   target parameter when nothing in the model uses it in a gate, and drop it otherwise.
   **Recommend (a) for the first export of each target,** and (b) once a given can say what it is
   for; (b) is the riskier one, since the line between a parameter and an access input is the
   author's intent, which a model does not state today.
9. **An upstream SQL expression that does not translate to Malloy.** (a) Skip the field, quoting
   the expression in the finding. (b) Write it as a raw SQL expression and report it approximated.
   **Recommend (a):** a raw expression widens the contract to every column and hides dialect from
   the fixture runs, and a skipped field is one line for the author to write.

10. **How an imported field gets an annotation** (`#(rollup)`, `#(classification)`, a `#(doc)`
    override, and the suggested rollup `fix`). `generated/` is never edited by hand, and an
    `extend` cannot re-annotate a field it inherits ("Cannot redefine"). (a) An overlay file that
    Publisher reads at load and applies to the generated fields. (b) A committed annotations file
    (name and format pending: Kyle) that the importer reads and emits into the generated files at
    import, so the model text carries every annotation and the staleness check covers it. (c)
    Malloy support for annotating an inherited field in an `extend` (a Malloy ask). **Recommend
    (b) now, and (c) as the Malloy ask that later retires the file:** the generated text stays the
    single truth, with no load-time merge a reader cannot see in the model, and it works with
    today's compiler.
11. **`#(test)` on a type's fields, and the upstream tests an import translates.** (a) Make a
    type field a `#(test)` placement, carried onto the source's column, as the #2447 style needs
    (a change to testing D2), and have every importer translate the upstream tests it can read (a
    dbt `unique`, `not_null` or `relationships` test, a declared primary key, a Snowflake or
    Databricks key) into notes there. (b) Keep D2 as it is, and have the importer write keys as
    source-level `unique=[…]` on the generated source and drop the rest, reported. **Recommend (a),
    with (b) as the stopgap** until T1 accepts the placement.
12. **The `upstream.tool` vocabulary.** (a) The system that owns the definition: `dbt` for
    everything from a dbt project, metrics included, then `snowflake`, `databricks` and `ossie`,
    with `id` telling a metric from a model (`metric.…` or `model.…`). (b) The engine: `metricflow`
    for a metric, `dbt` for a model. **Recommend (a):** it matches the check format's example and
    the `dbt-*` codes, and one dbt project gives one tool.
13. **`##! experimental.givens` in generated files,** when a Databricks metric view's parameters
    import as givens. (a) Write the flag in each generated file that declares one. (b) Skip a
    parameterized metric view, reported, until givens leave experimental. **Recommend (a),** for the
    reason item 2 gives: a flag does not cross an import, so hand-written files stay flag-free.

Not verified for this draft: Databricks metric views' overall release status (the pages read label
individual features Beta and the rest without a status); which Ossie version `export_to_ossie`
writes; whether a metric-view query can be forced past its materialization; whether
`DESCRIBE TABLE EXTENDED … AS JSON` needs only `SELECT` on the view; and whether
`SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML` reads a `SNOWFLAKE` custom extension. The Snowflake
Ossie functions and the semantic-view query rules were re-checked on 2026-12-11 against the pages
linked above.
