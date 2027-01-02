# serve

## Purpose

Turns committed manifest entries into what a query may read, and answers a
query from a stored table or declines. Four legs answer: the view leg (a
persisted view called exactly), the query leg (a persisted named query called
exactly), the rollup leg, and the served copy (the author's source re-rooted on
its stored table, gates and all). Served equals live (rows, result types and
annotations), or the leg declines and the query is answered live. It also
reports, per persisted source, whether it can be served and why not, and per
query, which leg answered and why the others declined (the path report).

It does not plan tables (`../plan/`), build them (`../run/`), or own the shared
domain types: the binding store and its pin, the admission decision and leg
declines live in [`../domain/`](../domain/README.md). The layer as a whole, its
principles and glossary are in [`../README.md`](../README.md); the user-facing
contract is [`docs/materialization.md`](../../../../../../docs/materialization.md).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

Materialization's one public entry is [`../index.ts`](../index.ts) (lint rule
R10). From here it re-exports `connectionMismatch` and `connectionsByAddress`
([`bind.ts`](./bind.ts)), `typeDeclaration` and `ServedColumn`
([`served_copy.ts`](./served_copy.ts)), and the collation readers' `catalogIO`
and BigQuery reads.

Inside `materialization/`, the facade and its helpers call:

- [`bind.ts`](./bind.ts): `bindDatabaseEntries`, `deriveDatabaseServeBindings`,
  `applyObservedColumns` (from `binding_lifecycle.ts`, `serve_verdicts.ts`).
- [`scope_facts.ts`](./scope_facts.ts) `recordScopeFacts` and
  [`source_capability.ts`](./source_capability.ts)
  `readStringCapabilities` / `refreshStringCapabilities`, at every bind commit
  (`binding_lifecycle.ts`; `simulation_facts.ts` reads the capabilities too).
- [`serve_verdict.ts`](./serve_verdict.ts) `computeServeVerdicts`, called from `../serve_verdicts.ts`; its types are
  read by `package_warnings.ts`, `freshness_status.ts`,
  `materialization_summary.ts`, `package_materialization.ts`,
  `binding_lifecycle.ts` and `service/package/model.ts`, among others.
- [`native_schema_notices.ts`](./native_schema_notices.ts)
  `nativeSchemaNotices` and `SERVED_COPY_WARNING_CODE` from
  [`served_copy_serve.ts`](./served_copy_serve.ts) (from `package_warnings.ts`).

The query pipeline imports some files directly. Each such import is an
allowlisted edge in `packages/server/materialization_allowlists.mjs` (step
`2n`), not a public entry:

- `service/package/model.ts`: `ServedCopyServe`, `RollupVariantServe`,
  `PersistedViewServe`, `makeLegs` and the verdict types.
- `service/query/query_serving.ts`: `ReadAdmission`
  ([`read_admission.ts`](./read_admission.ts)), the legs, `buildQueryPath`
  ([`query_path.ts`](./query_path.ts)).
- `service/query/model_serving.ts` and `service/model/model_policy.ts`: the
  `Answer` type, the served copy, the path report.

## Domain model

- **Leg** ([`leg.ts`](./leg.ts)): `{ kind, applies, attempt }`. `kind` is
  `view`, `query`, `rollup` or `served`. `makeLegs` returns the legs for one
  pin, in that order, adding the served copy only when the pin binds a table it
  re-roots.
- **LegAnswer** and **Answer** ([`leg.ts`](./leg.ts)): what a leg hands back
  (the runnable query, the tables and gate tables it read, the virtual map, the
  re-rooted source IDs), and the routed result: `live`, or a leg's answer with
  `pastEntryPointGate` and `runFailed`. Every report of a query reads the
  `Answer`. `ServedFrom` is `database`, `extract` or `live_fallback`.
- **Reroot** and the pair shapes ([`served_copy.ts`](./served_copy.ts)): a
  persisted source's declaration pointed at its stored table, and a join read
  through its pair table. `ServedCopyProblem` and `SourceDecline`
  ([`served_copy_types.ts`](./served_copy_types.ts)) are why a copy did not
  answer.
- **RecordedScopeFacts** ([`scope_facts.ts`](./scope_facts.ts)) and
  **StringCapabilities** ([`source_capability.ts`](./source_capability.ts)):
  facts recorded at bind for read admission (what each named source's gates and
  row scope read, and how its strings compare live). No query recomputes them.
- **ServeVerdict** ([`serve_verdict.ts`](./serve_verdict.ts)): per persisted
  source, `verdict` is `serves`, `awaiting_build`, `live` or `extract`, with a
  reason, message, fixes and freshness state.
- **The path report** ([`query_path.ts`](./query_path.ts)): which leg
  answered, what it read, why the others declined.

Whether a leg's answer is used is one decision, `admitRead`
([`../domain/admission.ts`](../domain/admission.ts)): the row scope, the
caller's own filters, the result's order and grouping, and, past an
entry-point gate, the gate policy, exactness, zone and collation.
[`read_admission.ts`](./read_admission.ts) is its shell: it gathers the facts
the decision asks for, each only when asked. Collation is judged by
`collationLookup` ([`admission_lookup.ts`](./admission_lookup.ts)) from what
the bind and the build recorded; no query reads the warehouse for it.

## Architecture

### Modules

| Module                       | Responsibility                                                                                                                                                                                                                                                                      | Read by                                                                                                  |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `bind.ts`                    | The bind: committed entries joined to the plan as bindings and database entries, and what it declines                                                                                                                                                                               | the facade (`binding_lifecycle.ts`, `serve_verdicts.ts`), `index.ts`                                     |
| `scope_facts.ts`             | What each named source's gates and row scope read, and its gate and composite flags, recorded at every bind commit for read admission's lookups                                                                                                                                     | `binding_lifecycle.ts`, `read_admission.ts`, the served copy                                             |
| `source_capability.ts`       | How each source of a model compares its strings live, read at every bind and kept in the version's facts, for read admission's lookups                                                                                                                                              | `binding_lifecycle.ts`, `simulation_facts.ts`, `admission_lookup.ts`                                     |
| `access_terms_stored.ts`     | Whether stored tables may answer a query, by what its access rules compare (`storedMayAnswer`)                                                                                                                                                                                      |
| `string_answers.ts`          | The same of a version that serves from its file: what to ask (`stringQuestions`), a database's answers (`askStrings`), and which earlier ones stand. It compiles nothing and runs no query                                                                                          | `index.ts`, `binding_lifecycle.ts`                                                                       |
| `read_admission.ts`          | The admission shell: per query, gathers the facts `admitRead` decides a stored answer by, the collation probes through a port, and maps its verdict to the router's terms                                                                                                           | `query_serving.ts`                                                                                       |
| `admission_lookup.ts`        | The collation probe port answered by lookups: the source side from what the bind read (`source_capability.ts`), the stored side from each table's column contract (a column read through a query-shaped base by its stored upstream's, when the table records it was built over it) | `read_admission.ts`                                                                                      |
| `inexact_members.ts`         | Whether a condition would be judged on a joined number that a stored table's record does not give exactly, by the types its contract records; and whether a query reads a stored field over a name that is declared again                                                           | `read_admission.ts`                                                                                      |
| `leg.ts`                     | A leg, the legs for one pin (`makeLegs`), and the `Answer` every report of a query reads                                                                                                                                                                                            | `model.ts`, `model_serving.ts`, `query_serving.ts`, `read_admission.ts`                                  |
| `composite_member.ts`        | Whether a served answer resolves a composite source to the member live resolves it to                                                                                                                                                                                               | `leg.ts`                                                                                                 |
| `served_copy.ts`             | The re-root rewriter: a persisted source's declaration pointed at its stored table                                                                                                                                                                                                  | the served copy's modules, the view leg, `stored_typed_source.ts`, `index.ts`                            |
| `served_copy_serve.ts`       | The served copy as a leg: compile, guard each re-root, answer or decline                                                                                                                                                                                                            | `model.ts`, `model_serving.ts`, `query_serving.ts`, `leg.ts`, `package_warnings.ts`                      |
| `copy_report.ts`             | What a compiled copy says of its sources, as plain data, for a version that keeps no model in memory: what it re-rooted, read through a base or declined, and what the verdicts and warnings read                                                                                   | `served_copy_serve.ts`, `../serve_verdicts.ts`, `../written_compile.ts`                                  |
| `served_copy_compiler.ts`    | The served copy's compile passes: each step down a re-root's ladder when the copy does not compile or loses what live has, and the problems they leave                                                                                                                              | `served_copy_serve.ts`                                                                                   |
| `served_copy_columns.ts`     | The served copy's column planning: the `type:` columns a re-root declares of its stored table, the joins it inlines as records, its big-integer reads, and how a left-out column is named                                                                                           | the served copy's modules, `native_schema_notices.ts`                                                    |
| `served_copy_pairs.ts`       | The served copy's pair tables: which pairs a query reads, the checks before one answers, and the re-root that reads a join through its pair                                                                                                                                         | `served_copy_serve.ts`                                                                                   |
| `cut_zones.ts`               | The time zone a joined source's stored day was cut in, read off the compiled sources                                                                                                                                                                                                |
| `served_copy_checks.ts`      | The served copy's answer-time checks: decline a query the copy would not answer as live does (no re-rooted table read, an opted-out source, another time zone, a record join's grain or annotations, a gate column left out)                                                        | `served_copy_serve.ts`                                                                                   |
| `served_copy_lanes.ts`       | The served copy's compile cache: per lane, which compiled copy a request reuses, rebinds, joins or starts, and which one a lane keeps                                                                                                                                               | `served_copy_serve.ts`                                                                                   |
| `served_copy_containment.ts` | A re-root that fails to compile steps that source alone back to live                                                                                                                                                                                                                | `served_copy_serve.ts`, `served_copy_compiler.ts`                                                        |
| `served_copy_config.ts`      | The config a served copy compiles with: the package's connections under its own config, carrying only the extract guard                                                                                                                                                             | `served_copy_serve.ts`                                                                                   |
| `served_copy_types.ts`       | The served copy's shared shapes: a compiled copy, one answer in progress, a copy's problem                                                                                                                                                                                          | the served copy's modules, `serve_verdicts.ts`                                                           |
| `bindings.ts`                | The virtual map a served copy compiles with (`buildVirtualMap`), and whether a source opts out (`#@ -persist`, `optsOutOfPersist`)                                                                                                                                                  | `served_copy_serve.ts`                                                                                   |
| `sql_embed_reads.ts`         | Which stored sources a `.sql()` source embeds bare (`%{ x }`), which the copy leaves as written alone (`sql_embed_bare`)                                                                                                                                                            | `served_copy_serve.ts`                                                                                   |
| `view_variants.ts`           | The view leg, and the variant pieces the query leg shares (`PersistedResultLeg`)                                                                                                                                                                                                    | `model.ts`, `query_serving.ts`, `leg.ts`, the query and rollup legs                                      |
| `query_variants.ts`          | The query leg: persisted named queries, over the view leg's columns, regroup rule and table lookup                                                                                                                                                                                  | `leg.ts` (re-exported for `model.ts`)                                                                    |
| `rollup_variants.ts`         | The rollup leg                                                                                                                                                                                                                                                                      | `model.ts`, `query_serving.ts`, `leg.ts`                                                                 |
| `rollup_gates.ts`            | The rollup leg's gate proofs: a variant past an entry-point gate or a re-applied given-reading term answers only when its gates are provably live's                                                                                                                                 | `rollup_variants.ts`                                                                                     |
| `rollup_query_kind.ts`       | What kind of query met a rollup, one of five words, and how many named views it reads: for the path report and the access record                                                                                                                                                    | `query_path.ts`, `rollup_variants.ts`                                                                    |
| `rollup_zone.ts`             | The rollup leg's time-zone rule: whether a query that sets its own `timezone:` may read a rollup built in the model's zone                                                                                                                                                          | `rollup_variants.ts`                                                                                     |
| `rollup_variant_text.ts`     | The Malloy text of a rollup variant's query model: its flag line and imports, and the source declared over the rollup                                                                                                                                                               | `rollup_variants.ts`, `rollup_zone.ts`                                                                   |
| `join_rollup.ts`             | Answering a joined source's measures from its rollup through the join                                                                                                                                                                                                               | `rollup_variants.ts`, `rollup_variant_text.ts`                                                           |
| `run_target.ts`              | The name a query's run target is read under when it is a source the model names unchanged, imported ones included: the view, query and rollup legs answer only such a call                                                                                                          | the view, query and rollup legs                                                                          |
| `stored_typed_source.ts`     | The typed source a persisted result's stored table is read through                                                                                                                                                                                                                  | the view leg (and so the query leg), the rollup leg                                                      |
| `variant_compile_cache.ts`   | One leg's compiled variants by key: shared in flight, failures kept, cleared per context and bindings, bounded                                                                                                                                                                      | the view and rollup legs (the query leg through the view leg's base class)                               |
| `saved_copy.ts`              | A served copy, or the variant of one stored result, as a save holds it, and opened again over the tables bound now, with no compile                                                                                                                                                 | every leg; `written_compile.ts`                                                                          |
| `declaring_file_variant.ts`  | The declaring-file overlay the rollup and view legs compile a caller's text over                                                                                                                                                                                                    | the rollup and view legs                                                                                 |
| `author_imports.ts`          | The `import` lines a variant writes so a caller's text compiles unchanged                                                                                                                                                                                                           | `declaring_file_variant.ts`, the rollup leg                                                              |
| `compile_timing.ts`          | What the legs report of their compiles for the query pipeline to count: each served-copy pass, on a load worker or inline, and each view, query or rollup variant, with how long it took                                                                                            | the served copy, `leg.ts`, the view and rollup legs                                                      |
| `query_walks.ts`             | What admission reports for the query pipeline to count: each walk of the IR for a fact a compile or bind did not record                                                                                                                                                             | `read_admission.ts` (which re-exports `reportQueryWalk`), the rollup leg, the served copy                |
| `serve_verdict.ts`           | Whether each persisted source can be served, and why not                                                                                                                                                                                                                            | `model.ts`, the facade, `package_warnings.ts`, `freshness_status.ts`, the summary, `query_path.ts`       |
| `native_schema_notices.ts`   | The database tables bound with no captured warehouse type for a big-integer column (`database-native-type-missing`)                                                                                                                                                                 | `package_warnings.ts`                                                                                    |
| `query_path.ts`              | The path report: which leg answered, what it read, why the others declined                                                                                                                                                                                                          | `query_serving.ts`, `model_serving.ts`, `model_policy.ts`, `serve_verdicts.ts`, the view and rollup legs |
| `whole_query.ts`             | Which model answers a whole query, the form or the base model, and the refusal when a source that must not be live has no table of its own to read                                                                                                                                  | `index.ts`                                                                                               |

[`collation/`](./collation/README.md) holds the per-dialect reads of a
warehouse's string collation behind the bind's source capability and the
build's column contract; the policy over those reads stays in
`admission_lookup.ts`.

### Pinning and caches

Every leg reads tables through one pin
([`../domain/binding.ts`](../domain/binding.ts)): the query pipeline pins the
model's snapshot once, before routing, and passes it to each leg, the run and
the path report. A leg's compile cache follows the snapshot's bindings by
identity. The served copy's cache is keyed instead on what its compile reads
of the bindings (everything but their freshness), so a rebind that moves only
a table's data-as-of instant reuses the compiled copy, rebound to the pin's
bindings.

### Dependencies

In: `../domain/`, `../text/`, `../reads/`, `service/model/ir/` and other
`service/model/` files, `service/core/`, and `service/governance/` (gate
classification, givens, the access record, the query governor); also a few
names from `service/connections/`, `service/duckdb/`, `service/extracts/`
(`extract_rerooter`) and the `ConsideredVariant` type from
`service/query/query_router.ts`. `plan/`, `run/` and `serve/` never import one another
(lint rule R8); the two remaining `plan/persist_dynamic_terms` imports (from
`served_copy_columns.ts` and `served_copy_compiler.ts`) are allowlisted with
the step that removes them, in `packages/server/materialization_allowlists.mjs`.
This layer reads no setting and no clock (H6), and emits no metrics. Three modules log a failed compile once per variant, then at
debug: `view_variants.ts`, `rollup_variants.ts` and `served_copy_serve.ts`
(allowlisted under H5). The one warehouse read is the collation probe, behind
its port.

Out: the facade (`../binding_lifecycle.ts`, `../serve_verdicts.ts`,
`../package_warnings.ts` and the other files listed under Interface),
`../index.ts`, and the query pipeline (`service/package/model.ts`,
`service/query/`, `service/model/model_policy.ts`).

### Adding a leg

A new leg is one module here implementing `Leg` ([`leg.ts`](./leg.ts)), an
entry in `makeLegs`, and rows in
[`../domain/leg_decline.ts`](../domain/leg_decline.ts).

## Where to start reading

1. [`leg.ts`](./leg.ts): what a leg is and how the legs for one pin are made.
2. [`read_admission.ts`](./read_admission.ts), then `admitRead` in
   [`../domain/admission.ts`](../domain/admission.ts): how a leg's answer is
   accepted or declined.
3. [`served_copy_serve.ts`](./served_copy_serve.ts) with
   [`served_copy.ts`](./served_copy.ts): the served copy and its re-root.
4. [`query_path.ts`](./query_path.ts): how the outcome is reported.
