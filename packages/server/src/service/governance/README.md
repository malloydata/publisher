# Governance

Where a caller's query is **authorized** and where the compiled model is
**read**. Gates (`#(authorize)` and `#(access_filter)`), givens, the
`#(carries)` ceiling, caller joins and the row-level graft are all decided here,
and this is the only code that turns a compiled query into something that may
run. `ir/` is the server's one reader of Malloy's compiled IR. In
[server-domain.md, Appendix E.2](../../../../../docs/design/server-domain.md#e2-layer-order)
`governance/**` is the core of the planned **model layer** (`service/model/`,
SD-Q8), below the subdomains that read it. That move is planned. Today it sits
under `service/`. The user-facing contracts are
[`docs/authorize.md`](../../../../../docs/authorize.md),
[`docs/row-level-access.md`](../../../../../docs/row-level-access.md) and
[`docs/givens.md`](../../../../../docs/givens.md). As the operating model says,
these controls enforce a policy only behind an authenticating gateway that sets
the givens
([`docs/security-posture.md`](../../../../../docs/security-posture.md#operating-model-a-microservice-behind-your-gateway)).

## The model

**`QueryGovernor`** (`query_governor.ts`) is the authorization half of a
`Model`. Each `Model` constructs one (`service/package/model.ts`) over a
`GovernorHost`, the model's compiled state and its query-boundary answers, read
live. It never imports `model.ts` (rule R3). It holds caches derived from the
compiled model (entry-point gates by source, the gate-given names) and no
cross-request state. Its decision is `govern(request, compiled)`, a fixed
sequence where any step refuses by throwing:

1. **boundary**: the compiled query boundary (404) for an admission the early
   check deferred, then the caller's own joins;
2. **locks**: every entry-point gate decided, and a request-declared entry
   point proven not laundered;
3. **caller joins**: each join the caller wrote, gated as an extra run target;
4. **graft and proof**: row-level conditions grafted onto one copied model and
   proven to have landed;
5. **bind guards**: every filter proven to read the field it was written
   against;
6. **ceiling**: `#(carries)`, except under the audited bypass.

`check` is the same decision for `/compile`, which never runs the result.
`governBuild` governs a query routed over stored tables to fill a table, and
fails closed on anything caller-dependent (`BuildQueryCallerDependentError`).
`GovernDecision` (the enforced gates and grafts) goes to the access record.

**Runnables** (`governed_runnable.ts`, rule K-1 "policy over data",
[`docs/materialization-architecture.md`](../../../../../docs/materialization-architecture.md#policy-over-data-rule-k-1)).
A compiled query becomes one of two type brands, with no SQL method on either.
A `CallerRunnable` is minted only by `govern()` and turned into rows only by
`query_execution.ts`. A `BuildRunnable` is minted from an author's
declaration or by `governBuild` and turned into SQL only by
`build_statement.ts`. `CheckedRunnable` is `check`'s result, which only
`compiledSQL` accepts. Running an ungoverned runnable is a compile error.
`governed_runnable_audit.spec.ts` and `sql_generation_sites.spec.ts` pin the
minters and the SQL sites.

**The gate walk** (`gate_plan.ts`, `gatePlan`) is the one inheritance walk:
which gates apply to a struct _as an entry point_, per route, and where each
was read. It walks own notes or the nearest ancestor's, then the base of a
`query_source`, which derivation cannot launder, then a composite's resolved
member. It never walks a join, because a gate governs the source it is declared
on. Three adapters read it: `gate_classification.ts` (request path),
`gate_registry_walk.ts` (package load) and `entities/access_gates.ts`
(the entities report). `gate.ts` is the gate record (`gateOf`: a body and the
givens it reads).

**Givens** (`givens.ts`). `GivenBinder` checks a caller's given values against
a model's declarations. It is shaped like the Malloy API that would replace it
(`Model.bindGivens`). Its error predicates say which failures are given
failures.

**The oracle** (`oracle_guard.ts`). Pre-compile checks on the request _text_,
so a refused caller hears the gate's 403 rather than a compile error that
confirms a locked source's schema. They are advisory and can only over-deny.
`govern()` decides again on the compiled query, unconditionally.

Locks: none. Everything here is per-request computation over a compiled model
the caller holds.

## Map

| File                   | Holds                                                                                                                         |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `query_governor.ts`    | `QueryGovernor`: `govern`, `check`, `governBuild`, locks, caller joins, graft and proof, bind guards, ceiling, `GovernorHost` |
| `governed_runnable.ts` | The `CallerRunnable`, `BuildRunnable` and `CheckedRunnable` brands and their minters                                          |
| `gate_plan.ts`         | `gatePlan`, the one gate-inheritance walk, over a `GateGraph`                                                                 |
| `gate.ts`              | The gate record and its givens                                                                                                |
| `givens.ts`            | `GivenBinder` and the given-failure predicates                                                                                |
| `oracle_guard.ts`      | `OracleGuard`: the advisory pre-compile checks                                                                                |
| [`ir/`](ir/README.md)  | The one reader of Malloy's compiled IR: model, source graph, prepared query, notes, fields, reads                             |

## Seams

- **Depends on:** the flat model-layer files of Appendix E.2 that the
  governor composes. These are `authorize.ts`, `authorize_lock.ts`,
  `authorize_routes.ts`, `caller_joins.ts`, `gate_classification.ts`,
  `filter_binding_guard.ts`, `classification.ts`, `model_policy.ts`,
  `model_runtime.ts`, `surface_view.ts`, `query_text.ts`, `given.ts`,
  `annotations.ts` and `filter.ts`, plus `access_record.ts`, `authorize_metrics.ts`
  and `errors.ts`. Several of them import `governance/` back
  (`authorize.ts`, `caller_joins.ts`, `given.ts`, `gate_classification.ts`
  and `filter_binding_guard.ts`), which is the cycle Appendix E's model layer
  would close by moving them together.
- **Rule R9:** `governance/` imports nothing of materialization but
  `materialization/domain/`.
- **Depended on by:** `service/package/model.ts` (constructs the governor),
  `model_serving.ts`, `query_execution.ts`, `compile_source.ts`,
  `build_statement.ts`, `model_info.ts`, `report_manifest.ts`,
  `join_bypass.ts`, `sql_embed_gates.ts`, `retrieval/model/package_entities.ts`,
  and materialization's serve layer (`serve/leg.ts`, `rollup_gates.ts`,
  `rollup_variants.ts`, and `plan/rollup_compile.ts` for `mintBuildRunnable`).
  `ir/` has many more readers, listed in its README.
