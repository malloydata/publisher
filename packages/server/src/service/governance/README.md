# governance

## Purpose

Access control for a caller's query. Gates (`#(authorize)` and
`#(access_filter)`), givens, `#(filter)`, `#(classification)` and the
`#(carries)` ceiling, caller joins, the row-level graft and the proofs that
it landed, the published surface, and the access record are all decided
here. This is the only code that turns a compiled query into something that
may run.

The user-facing contracts are [`docs/authorize.md`](../../../../../docs/authorize.md),
[`docs/row-level-access.md`](../../../../../docs/row-level-access.md),
[`docs/givens.md`](../../../../../docs/givens.md),
[`docs/classification.md`](../../../../../docs/classification.md) and
[`docs/access-record.md`](../../../../../docs/access-record.md). These controls
enforce a policy only behind an authenticating gateway that sets the givens
([`docs/security-posture.md`](../../../../../docs/security-posture.md#operating-model-a-microservice-behind-your-gateway)).

What it does not do:

- Read Malloy's compiled IR itself. The one IR reader is
  [`../model/ir/`](../model/ir/README.md).
- Hold a `Model`. `Model` (`../package/model.ts`) constructs the governor
  and hands it what it needs through `GovernorHost`; lint rule R3 forbids
  importing `model.ts` from here.
- Run SQL or execute queries. That is `../query/` (`query_execution.ts`) for
  callers and materialization's build for tables.
- Plan or serve stored tables. Materialization (`../materialization/`) reads
  this directory's gate classification and surface; rule R9 lets this
  directory import only `materialization/domain/` back.

## Interface

**Public files:** every file (an open library).

`governance/` is an open library in `MODULE_PUBLIC`
([`module_public.mjs`](../../../module_public.mjs)), held by the layer rules
instead. The entry points most used from outside:

- [`query_governor.ts`](./query_governor.ts): `QueryGovernor`
  (`govern`, `check`, `governBuild`, `lockOutcome`, `assertAuthorized*`),
  `GovernorHost`, `GovernRequest`, `GovernDecision`,
  `BuildQueryCallerDependentError`. Constructed by `package/model.ts`; also
  used by `query/`, `materialization/serve/` and the test helpers.
- [`governed_runnable.ts`](./governed_runnable.ts): the `CallerRunnable`,
  `BuildRunnable` and `CheckedRunnable` brands and their minters. Used by
  `query/`, `compile/` and `materialization/plan/`.
- [`build_statement.ts`](./build_statement.ts): the one place a
  `BuildRunnable` becomes SQL. Used by `materialization/plan/`, `extracts/`
  and `query/`.
- [`access_record.ts`](./access_record.ts): `withAccessRecord`,
  `recordRefusal`, `summarizeQueryAccess`, `flushPendingAccessRecords`.
  Used by the adapters (`controller/`, `routes/`, `mcp/`), `usecases/`,
  `retrieval/search/`, `query/`, `materialization/serve/`,
  `package/model.ts` and `server_root/health.ts`.
- [`gate_classification.ts`](./gate_classification.ts),
  [`authorize.ts`](./authorize.ts),
  [`authorize_routes.ts`](./authorize_routes.ts): gate classification and
  annotation parsing, read heavily by `materialization/{plan,serve,reads}/`,
  `model/`, `package/` and `compile/`.
- [`classification.ts`](./classification.ts),
  [`classification_findings.ts`](./classification_findings.ts): field
  classes, lineage and ceilings. Used by `package/`, `package/load/`,
  `materialization/`, `retrieval/model/` and `deprecated/`.
- [`given.ts`](./given.ts), [`givens.ts`](./givens.ts): the given surface
  and `GivenBinder`. Used by `compile/`, `query/`, `model/`, `package/`,
  `entities/`, `reports/` and `materialization/`.
- [`filter.ts`](./filter.ts): `#(filter)` parsing and injection. Used by
  `query/`, `usecases/`, `model/`, `package/`, `entities/` and
  `controller/`.
- [`surface_view.ts`](./surface_view.ts): `withSurface`, `surfaceOf`. Used
  by `query/`, `compile/`, `package/` and `materialization/serve/`.
- [`discovery_lock.ts`](./discovery_lock.ts): which sources discovery omits
  for a caller. Used by `controller/`, `mcp/tools/`, `compile/` and
  `package/`.
- [`access_gates.ts`](./access_gates.ts): gate resolution for reporting
  (never deciding). Used by `entities/`, `retrieval/model/`, `package/` and
  `controller/`.

## Domain model

- **Gate** ([`gate.ts`](./gate.ts), `Gate`): one `#(authorize)` or
  `#(access_filter)` body and the givens it reads. `#(authorize)` asks about
  the source; `#(access_filter)` asks about rows
  ([`authorize_routes.ts`](./authorize_routes.ts)). A body is a narrow
  grammar Publisher parses itself
  ([`authorize_grammar.ts`](./authorize_grammar.ts)).
- **Gate walk** ([`gate_plan.ts`](./gate_plan.ts), `gatePlan`): the one
  inheritance walk. Which gates apply to a struct as an entry point, per
  route: own notes or the nearest ancestor's, plus the base of a
  `query_source`, plus a composite's resolved member. It never walks a join.
  Its adapters are `gate_classification.ts` (request path),
  `gate_registry_walk.ts` (package load) and `access_gates.ts` (reports).
- **Lock outcome** ([`authorize_lock.ts`](./authorize_lock.ts),
  `LockOutcome`): `admit`, `deny` or `unresolvable`, decided from the
  compiled condition, never the annotation text.
- **Govern decision** (`GovernDecision`, `EnforcedGates`): the gates
  enforced and the grafts applied, carried to the access record.
- **Runnables** ([`governed_runnable.ts`](./governed_runnable.ts), rule K-1
  "policy over data",
  [`docs/materialization-architecture.md`](../../../../../docs/materialization-architecture.md#policy-over-data-rule-k-1)).
  A compiled query becomes one of three type brands with no SQL method. A
  `CallerRunnable` is minted only by `govern()`. A `BuildRunnable` is minted
  from an author's declaration or by `governBuild()` and turned into SQL only
  by `build_statement.ts`. A `CheckedRunnable` is `check()`'s result, which
  never runs. `governed_runnable_audit.spec.ts` and
  `sql_generation_sites.spec.ts` pin the minters and SQL sites.
- **Givens** ([`given.ts`](./given.ts), [`givens.ts`](./givens.ts),
  [`given_type.ts`](./given_type.ts)): `MalloyGiven` and its API and control
  shape; `GivenBinder` checks a caller's values against a model's
  declarations.
- **Classification** ([`classification.ts`](./classification.ts)):
  `FieldClassification`, `SourceLineage`, `Ceiling`. A field carries a set
  of classes; a source's `#(carries)` caps what an entry point may expose.
- **Caller join** ([`caller_joins.ts`](./caller_joins.ts), `CallerJoin`):
  a join the caller wrote, resolved to the model sources it reaches and gated
  as an extra run target.
- **Access record** ([`access_record.ts`](./access_record.ts),
  `AccessRecord`): one structured line per query-route call, emitted to the
  log and the active span. [`workload_shape.ts`](./workload_shape.ts) adds
  the query's literal-free shape.

## Architecture

**The governor.** `QueryGovernor` ([`query_governor.ts`](./query_governor.ts))
is the authorization half of a `Model`. It reads the model through
`GovernorHost` and keeps only caches derived from the compiled model.
`govern(request, compiled)` runs a fixed sequence, and any step refuses by
throwing:

1. **boundary**: the compiled query boundary (404), then the caller's own
   joins;
2. **locks**: every entry-point gate decided, and a request-declared entry
   point proven not laundered;
3. **caller joins**: each join the caller wrote, gated as an extra run
   target;
4. **graft and proof**: row-level conditions grafted onto one copied model
   and proven to have landed;
5. **bind guards**: every filter proven to read the field it was written
   against ([`filter_binding_guard.ts`](./filter_binding_guard.ts));
6. **ceiling**: `#(carries)`, except under the audited bypass.

`check` is the same decision for `/compile`. `governBuild` governs a query
routed over stored tables to fill a table; it fails closed on anything
caller-dependent.

**Around the governor:**

- Pre-compile checks on request text
  ([`oracle_guard.ts`](./oracle_guard.ts), `OracleGuard`) are advisory. They
  exist so a refused caller hears the gate's 403 instead of a compile error
  that leaks schema. They can only over-deny; `govern()` decides again on
  the compiled query.
- Load-time checks: gate grammar and probes
  ([`authorize.ts`](./authorize.ts),
  [`gate_classification.ts`](./gate_classification.ts),
  [`gate_dimension.ts`](./gate_dimension.ts)), `sql()` sources that embed a
  gated source ([`sql_embed_gates.ts`](./sql_embed_gates.ts)), the one walk
  that says which whole-model checks have anything to look at
  ([`load_walk.ts`](./load_walk.ts)), and
  `#(access_filter)` on a composite
  ([`composite_row_filter.ts`](./composite_row_filter.ts)).
- The surface ([`surface_view.ts`](./surface_view.ts)): caller text compiles
  against a model with unpublished sources and queries removed from its
  namespace.
- Telemetry: [`authorize_metrics.ts`](./authorize_metrics.ts).

**Concurrency and state.** No locks. Work is per request over a compiled
model the caller holds. Two pieces of process state: `surface_view.ts`
keeps the request's surface rule in an `AsyncLocalStorage`, and
`access_record.ts` keeps the set of records still waiting for their storage
read, which shutdown flushes. No persistence; the access record goes to the
logger and the trace span.

**Dependencies in:** `@malloydata/malloy`; `../model/ir/` (compiled model,
prepared query, source graph); `../core/` (annotations, query text, Malloy
text, source identity); `../model/model_policy.ts` and `model_runtime.ts`;
`../logs/` and `../duckdb/storage_read.ts` (access record);
`../entities/internal_types.ts` (access gates); `../address/digest.ts`;
`../reports/notebook.ts`; and the `src/` root (`api`, `errors`,
`error_code`, `logger`, `redaction`, `settings`, `telemetry`, `test_seam`).

**Dependencies out:** `package/` (constructs the governor), `query/`,
`compile/`, `model/`, `entities/`, `reports/`, `deprecated/`,
`materialization/` (plan, serve, reads), `extracts/`, `retrieval/`, `mcp/`,
`controller/`, `routes/`, `usecases/`. The module plan is
[`docs/design/server-structure.md`](../../../../../docs/design/server-structure.md).

## Where to start reading

1. [`query_governor.ts`](./query_governor.ts): the header and `govern()`.
2. [`governed_runnable.ts`](./governed_runnable.ts): the brands that make
   ungoverned execution a compile error.
3. [`gate_plan.ts`](./gate_plan.ts): the one gate-inheritance walk.
4. [`access_record.ts`](./access_record.ts): what every query records.
