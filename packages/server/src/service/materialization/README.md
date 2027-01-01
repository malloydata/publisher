# materialization

## Purpose

Builds the tables a package's declarations ask for and answers queries from
them. Two mechanisms do that over one set of concepts: a **stored table**
(`#(materialize)`, `#(rollup)`, persisted views and named queries), answered
when, and only when, the answer equals live; and an **extract**
(`#(extract)`), a copy that replaces its origin and never answers live. The
contract is [`docs/materialization.md`](../../../../../docs/materialization.md)
for stored tables and [`docs/extracts.md`](../../../../../docs/extracts.md)
for extracts. This file is the domain model of record and the map of the
subdirectories.

This module owns the bindings of stored tables and extracts: it alone decides
whether a table still serves a source, and unbinds one that cannot. The rule
is [`docs/design/bindings.md`](../../../../../docs/design/bindings.md).

An author's positive `#@ persist` is retired: it fails the publish and the
load as `persist-retired`, naming the `#(materialize)` line to write.
`storage=` on a source or a rollup fails the load as `storage-retired`
([`docs/materialization.md`](../../../../../docs/materialization.md)).

It does not hold the extract scan, plan, bind or re-root: those are
`service/extracts/`. It does not authenticate or govern a query: gates and
`govern()` are `service/governance/`. The query pipeline
(`service/query/`) calls into it.

## Interface

**Public files:** `domain/` and `index.ts`.

Outside this directory, code imports only [`index.ts`](./index.ts) and
[`domain/`](domain/README.md) (lint rule R10). This module declares its
surface in `packages/server/eslint.config.mjs`, not in `module_public.mjs`.
It holds with two exceptions R10 names. First, `service/extracts` also imports the
declaration reader, `plan/declaration.ts` (R10 admits only these names:
`readRoute`, `declares` and `storageOf`). Through `index.ts` it would be an
import cycle: `index.ts` loads modules that load `service/extracts`, which
would read `index.ts` before it initializes. Second, `service/compile/saves`
imports `plan/stored_tables.ts`, which plans a version's stored tables for its file,
`plan/build_models.ts`, which makes what a run needs beside that file, and
`written_compile.ts`, which compiles the models over the tables: all run in the load
worker, and `index.ts` loads a database driver there.

- **`index.ts`** re-exports the package facade (`PackageMaterialization`
  from `package_materialization.ts`), the run service, the plan and serve
  entry points a caller needs, the host port types (`host.ts`), and a few
  helpers the extract describers read (`catalogIO`, the BigQuery dry run).
  It is imported by `boot/`, `controller/`, `retrieval/`, and in
  `service/`: `admin`, `compile`, `environment`, `extracts`, `inputs`,
  `package`, `package/load`, `server_root`, `syncs` and `versions`.
- **The package facade** (`package_materialization.ts`) is held by
  `service/package/package.ts`, one per package version. Its public surface
  is listed in `facade_surface.spec.ts`, so a member added or removed is a
  reviewed change. Callers reach its two lifecycles as its `plan` and
  `binding` members.
- Edges from outside that still bypass `index.ts` (for example
  `service/package/model.ts` and `service/query/query_serving.ts` reading
  `text/source_map.ts`) are listed, each with the step that removes it, in
  `packages/server/materialization_allowlists.mjs`.

## Domain model

**Mechanism** is one of `stored` or `extract`.

- **Stored:** a cache in the source's own warehouse. It must equal live (the
  R4 harness checks it). A declaration it cannot build is answered live. A
  table serves within its bound (`freshness.max`, or twice its window),
  marked stale past its window; past the bound its source falls back per its
  `freshness.fallback` (`live`, the default, answers live over a bound
  upstream; `refuse` answers 409 `SOURCE_REFUSED`).
- **Extract:** a copy in a managed DuckLake catalog that replaces its
  origin. It never answers live.

**Tier** is where a table lives: `database` (the source's own warehouse, the
only place a stored table builds) or `extract` (an extract's catalog). It is
one word on every wire field and metric label (`domain/vocabulary.ts`).

### Shared concepts, one implementation each

| Concept                                                     | One place                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The declaration reader (every route, `#(extract)` included) | `service/core/annotations/annotation_reader.ts` (`declaresRoute`, `sigilLineOpens`, over Malloy's route reader), with `plan/declaration.ts` reading what a declaration says. A ratchet counts every other tag parse or route regex, in materialization and `service/extracts` alike. A misspelled `#(extract)` is a near miss, which fails the load                                                                                                                                                                                                                                                                                                                                                           |
| Ownership: whether a source stores a table                  | `plan/declaration.ts` (`tableOwnerOf`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Query shape                                                 | the compiler's answer (`domain/query_shaped.ts`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Placement (`name=` beside the route's key)                  | `plan/declaration.ts` (`placementOf`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| The plan                                                    | one accessor, `getBuildPlan()`: stored entries and extracts in one plan (an extract's entry carries `extract`), joined by `plan/extract_plan.ts`. Code that must not see extracts says so, with `getBuildPlan({ mechanism: "stored" })`. Where the extracts could not be planned, the one plan is the stored entries marked `extractsUnplanned` (`withExtractsUnplanned`); reading it starts no planning, and a query on an extract or a run plans them again. `PlanLifecycle` holds the `PackagePlan` (stored tables) and the planned extracts side by side, since `PackagePlan` crosses the load worker before extracts are planned (that needs origin I/O). `getExtractPlan` serves an extract's planning detail                                    |
| Connection identity                                         | not unified: a stored address folds the connection's stored identity (`service/address/stored_identity.ts`, principal-free), an extract address the connection's identity (`service/extracts/extract_connection_identity.ts`). One function for both would move every stored address or every extract address                                                                                                                                                                                                                                                                                                                                                                                                 |
| The binding store and its pin                               | `Snapshot` (`domain/binding.ts`): a handle per table, each stored table under `stored:<address>` and each extract under its address, the refusing tables among them. A query pins it once (`pin`), and the pin resolves each handle once (`PinnedStore`: bound fresh or stale, live, or refused). The extract half is `domain/extract_resolution.ts`; a build run's half (which stored upstream tables one build reads) is `domain/build_resolution.ts`. The stale set a path report names and a declined covering table's refusal are the pin's too (`PinnedStore.stale`, `refusalAt`). A refused stored table is enforced by read admission, a refused extract by its connection (`ExtractBoundConnection`) |
| The exact-view-call predicate                               | `service/core/view_call.ts`, with two targets (the view leg's persisted view by sourceID, an extract's view by its IR location). The declaration spans and chain walks are still two: the served copy's over lexer tokens (`text/declaration_text.ts`), the extract re-root's over the parse tree (`service/extracts/extract_scan.ts`)                                                                                                                                                                                                                                                                                                                                                                        |
| Lossless widening                                           | `domain/lossless_widening.ts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| The watermark and lookback rule                             | `domain/watermark.ts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Build protocol and generations                              | every build commits a generation, an integer of 1 or more, monotonic per the address its table was built at (a stored entry's `builtAddress`, an extract's address). `domain/generation.ts`; the binding store holds every handle in one shape (`HandleEntry`)                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Build telemetry                                             | `publisher_materialization_build_total` and its duration and read-cost series, `kind="extract"` among the kinds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| The refusal record                                          | `RefusedSource` (`domain/types.ts`, keyed by `plan/refusal.ts`), its `tier` saying which mechanism refused                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| Gate policy                                                 | `domain/gate_policy.ts`, with a row for extracts; a gate refusal's name is `domain/gate_refusal.ts`'s                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Admission                                                   | whether an answer read from stored tables is used: one pure decision, `admitRead` (`domain/admission.ts`), over `ReadFacts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |

### Per-mechanism variations

| Concept               | Stored                                                                                                                                                                                                           | Extract                                                                                                                                                                                                          |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Address inputs        | the connection's stored identity, the compiled SQL, the table fold and the upstream schemas; the same in every package that compiles it                                                                          | the extract query's Malloy text and the definitions it reads, `into=`, the environment and package, and each read connection's identity; never the emitted SQL, so a Malloy upgrade alone does not re-address it |
| Physical write        | pre-build key checks, a staging table, the contract capture, a swap onto a stable name, the ownership mark, the post-build key checks, the ledger; an older generation's rows are gone once a newer one swaps in | a claim on the per-address head row, a write-once generation `<address>__g<N>`, the origin findings checked in the transaction, a tagged commit; an older full generation's table is kept until reclaimed        |
| Freshness consequence | `window` passed means stale: within the bound (`max`, or twice the window) the table serves, marked stale; past it `live` (the default) answers live and `refuse` refuses                                        | the same bound; past it readers are refused (`SOURCE_REFUSED`, `load-table-expired`)                                                                                                                             |
| Outcome fallback      | a valid declaration this deployment cannot build is refused alone and answered live                                                                                                                              | refused alone, and readers are answered 409                                                                                                                                                                      |
| Correctness invariant | equals live (R4)                                                                                                                                                                                                 | equals the origin at its `dataAsOf`, under its declared comparisons                                                                                                                                              |

### Principles

- **P1, text only.** A model is read and served through Malloy text, never
  by grafting `_modelDef`. An extract build moves data at the SQL level by
  design. IR objects are read only through `model/ir`, and a compiled query
  or source is walked only there or in `reads/`; ratchets in
  `layer_rules.spec.ts` freeze today's other walks by file.
- **P3, the outcome rule.** A malformed declaration fails the load. A valid
  one that cannot be served is refused alone and answered by its mechanism's
  fallback: stored answers live, extract answers 409. A skip is a reason in
  the path report. One named exception: an extract's origin-state hold (a
  bound generation keeps serving, with a warning).
- **P4, caller-dependent values are computed at read.** One named
  exception: an extract refuses (400 `EXTRACT_TIMEZONE_REFUSED`) a query
  that sets a `timezone:` other than the zone the copy was built in and
  reads a stored zone-dependent truncation, since that value was computed
  when the copy was built ([`docs/extracts.md`](../../../../../docs/extracts.md)).
- **P7, served equals live, with bindings content-addressed.** A stored
  table equals live, which the R4 harness proves. An extract equals its
  origin at `dataAsOf` under its declared comparisons, which the extract
  conformance harness proves on DuckDB and Postgres origins
  (`tests/component/r4/extract_conformance.component.spec.ts`).

### Glossary

| Term               | Meaning                                                                                                                                                                                                                                                           |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Declaration        | What an author wrote on one source to ask for a table                                                                                                                                                                                                             |
| Kind               | What a table holds (`TABLE_KINDS`, `domain/vocabulary.ts`): `materialize`, `pair` (an inlined join_many), `rollup`, `view` (a persisted view's table), `query` (a named query's table), and `persist`, kept for tables an earlier release built from `#@ persist` |
| Address            | A table's identity. A stored table's is its content address (`sourceEntityId`) and its connection; a physical name is never part of it. An extract's is `<target>__x<16 hex>`, also its `sourceEntityId` and the prefix of its generations' names                 |
| Refusal            | Plan decided not to build a declaration (wire: `refusedSources`)                                                                                                                                                                                                  |
| Omission           | Plan could not plan a declaration or file: it did not compile (wire: `omittedSources`, `omittedFiles`)                                                                                                                                                            |
| Run manifest       | What a run committed. "Manifest" alone is not used                                                                                                                                                                                                                |
| Manifest entry     | What a run committed about one table; the wire type                                                                                                                                                                                                               |
| Compiler manifest  | Malloy's `BuildManifest`, what a compile reads stored tables through                                                                                                                                                                                              |
| Binding            | One table as serving sees it: a stored table (handle `stored:<address>`), or an extract's bound generation (handle: its address)                                                                                                                                  |
| Leg                | A way to answer from stored tables: `view`, `query`, `rollup` or `served`                                                                                                                                                                                         |
| Served copy        | The `served` leg: the author's source re-rooted on its stored table, gates and all                                                                                                                                                                                |
| Re-root            | The text rewrite that points a source at its stored table or its extract's generation                                                                                                                                                                             |
| Leg decline        | A leg that does not answer one query; public form: the path report's `SkipReason`                                                                                                                                                                                 |
| Source decline     | A planned table not served for a source; public form: a serve verdict and a package warning                                                                                                                                                                       |
| Keeps gates        | A table, read, still enforces its source's gates, which `govern()` proves                                                                                                                                                                                         |
| Run store          | The catalog database's run, ledger and claim records                                                                                                                                                                                                              |
| Package plan       | A package's plan as plain data (`PackagePlan`): the one shape that crosses the load worker                                                                                                                                                                        |
| Run plan           | The run's compiled view of the package plan (`RunPlan`): its build data beside each table's live source, the connections and the key-check compilers                                                                                                              |
| Physical table     | A name in a place (a connection or a destination), compared by the keys of `domain/physical_table.ts`                                                                                                                                                             |
| Table ledger       | Who may drop a table a run built, over time: the rename rule and the drop rule, each keeping on doubt (`domain/table_ledger.ts`)                                                                                                                                  |
| Kept table         | A table a run replaced and Publisher keeps, with its reason, listed on the run record and as a package warning                                                                                                                                                    |
| Host-owned version | A version a host has bound or built: it never binds this server's own run store again. Held on the version's facade                                                                                                                                               |
| Read facts         | What admission judges a stored answer by (`ReadFacts`): the row scope, the caller's filters, the result's order, the gates, the collation probes' answers                                                                                                         |

## Architecture

### Layers

`domain/`, `text/` and `reads/` are pure (no I/O, logger, metrics, settings
or clock). `plan/`, `run/` and `serve/` are siblings over them and do not
import one another; only the facade composes them. An arrow is "may
import", type-only imports included.

```mermaid
flowchart BT
  subgraph pure["Pure: no I/O, logger, metrics, settings or clock"]
    D["domain/<br/>the vocabulary and its rules"]
    T["text/<br/>Malloy text in and out"]
    X["reads/<br/>what an expression reads"]
  end
  IR["model/ir<br/>the one reader of Malloy's IR"]
  P["plan/<br/>declarations to table plans;<br/>compiles, never runs"]
  R["run/<br/>builds, commit, reclaim"]
  S["serve/<br/>bind, legs, verdicts, path report"]
  F["index.ts and the package facade"]
  G["governance<br/>gates, govern()"]
  Q["query pipeline"]
  T --> D
  T --> IR
  X --> D
  X --> IR
  P --> T
  P --> D
  P --> X
  P --> IR
  R --> T
  R --> D
  S --> T
  S --> D
  S --> X
  S --> G
  S --> IR
  S -.->|type| Q
  P --> G
  X --> G
  R --> IR
  F --> P
  F --> R
  F --> S
  F --> D
  Q --> F
  Q --> G
```

The graph shows the layers and their edges to `model/ir`, governance and
the query pipeline. Each layer also imports `service/core/` and the `src/`
root leaves, and `run/` and `serve/` import `connections/`, `duckdb/` and
(`run/`) `sessions/`, `extracts/` and the `ApiConnection` type from
`package/model`.

The rules are checked mechanically: R5 to R12, R17, H5, H6 and H7 of the
import-direction lint (`eslint.config.mjs`), `layer_rules.spec.ts` (H3: each
README's module table names exactly its directory's modules; H4: every
export has an importer; and ratchets), and the rule specs beside it
(`*_rule.spec.ts`, for example `never_log_rule.spec.ts`: no log call
carries an error's text). Each ratchet starts from the violations the tree
had when it was added, listed with the step that removes it in
`packages/server/materialization_allowlists.mjs`, and only shrinks. The
rules are enforced, not yet fully true: `run/run_plan.ts` is the one door
from `run/` into `plan/`, and `serve/served_copy_columns.ts` and
`serve/served_copy_compiler.ts` read `plan/persist_dynamic_terms.ts`, all
allowlisted. Telemetry is emitted from `run/` and the facade (H5; three
`serve/` files still log, allowlisted); `run/` counts only through
`run/run_telemetry.ts` (H7). `plan/`, `serve/`, `domain/` and `text/` read no
setting (H6): the shell reads each once and passes it down.

### Subdirectories

| Directory                     | Holds                                                                                                                                                                                                                                                  |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`domain/`](domain/README.md) | The types and pure rules every layer shares: the vocabulary, the package plan, the binding store and its pin, admission, gate policy, generations, table names. The only part of the module, besides `index.ts`, outside code may import               |
| [`text/`](text/README.md)     | Malloy text in and out: the lexer, declaration readers and rewrites, the companion files, the source map, and the Compiler port (`GeneratedFiles`)                                                                                                     |
| [`reads/`](reads/README.md)   | What a compiled expression reads: the fields an entry point's gates read, the strings a result orders or groups by                                                                                                                                     |
| [`plan/`](plan/README.md)     | Declarations to table plans, refusals and omissions. It compiles and never runs                                                                                                                                                                        |
| [`run/`](run/README.md)       | Builds, the run's commit, claims and reclaim, the scheduler, extract builds. Its [`passthrough/`](run/passthrough/README.md) holds each passthrough origin's part in an extract build; its [`sql/`](run/sql/README.md) is each dialect's warehouse SQL |
| [`serve/`](serve/README.md)   | Binding, the serving legs (view, query, rollup, served copy), read admission, serve verdicts and the path report. Its [`collation/`](serve/collation/README.md) reads each dialect's string collations                                                 |

### Modules here

| Module                       | Responsibility                                                                                                                                                                                                      | Read by                                                                                                        |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `index.ts`                   | The module's one public entry                                                                                                                                                                                       | callers outside the module                                                                                     |
| `package_materialization.ts` | The package facade: one package version's materialization and host ownership, composing the lifecycles below for `Package` and `Environment`. It forwards neither lifecycle: callers reach its `plan` and `binding` | `index.ts`, `service/package/package.ts`                                                                       |
| `plan_lifecycle.ts`          | The facade's build plan over its life: load, stale, re-derive, wait until current; and the package's extracts beside it, joined into the one plan a host reads                                                      | the facade; its callers, as `plan`                                                                             |
| `extract_plan_state.ts`      | The package's extract plan as its loads make it, each planning bounded so a slow origin leaves the plan pending, never empty                                                                                        | `plan_lifecycle.ts`                                                                                            |
| `binding_lifecycle.ts`       | The facade's binding over its life: bind, commit, the lapse at a freshness edge, the unread retries, the rebind after a failed stored read, the carried-table hold, contract verdicts                               | the facade; its callers, as `binding`                                                                          |
| `plan_snapshot.ts`           | The tables that serve, from a plan and the entries bound to it: admission, key checks, contracts and freshness, as pure functions                                                                                   |
| `bind_version.ts`            | The bind of a version from its file: the plan at the settings of this moment, the tables a manifest, its row or a run names, and what serves of them. No model, no compile                                          |
| `written_models.ts`          | Which models answer from the tables bound to a version, each with its key; it reads no model                                                                                                                        |
| `written_compile.ts`         | Compiles one of them on the load worker, from its file's saved model: a served copy, or a rollup's, a stored view's or a stored query's                                                                             |
| `serve_verdicts.ts`          | The facade's serve verdicts, the preview, and the path report's catalog                                                                                                                                             | the facade                                                                                                     |
| `preview_tables.ts`          | The tables a dry run answers for: what a bind would be given had a run built every table of the plan                                                                                                                |
| `freshness_status.ts`        | Each stored table's freshness as status reports it: window and origin, state, next due, last skip reason                                                                                                            | the facade                                                                                                     |
| `access_warnings.ts`         | The warnings about a source's access rules: one that no stored table answers, a condition that may be one, and one over an extract                                                                                  |
| `package_warnings.ts`        | The package warnings and publish rejections materialization raises, as pure functions                                                                                                                               | the facade, `binding_lifecycle.ts`, `index.ts`                                                                 |
| `materialization_summary.ts` | One row per materialized item (refusals, failures, bound tables and serve verdicts joined), and the `/status` digest cut from it, as pure functions                                                                 | the facade, `binding_lifecycle.ts`, `index.ts`                                                                 |
| `host.ts`                    | What the module needs from the rest of the server, as interfaces it owns (the host port)                                                                                                                            | the facade, `run/`, `index.ts`, `binding_lifecycle.ts`                                                         |
| `simulated_build.ts`         | Simulated materialization's build: a run taken up to execution (plan, instructions, build SQL, predicted columns, contract, manifest entry) with nothing written                                                    | the facade, `binding_lifecycle.ts`, `index.ts`                                                                 |
| `simulated_columns.ts`       | The columns, collations and contract a simulated table is predicted to hold                                                                                                                                         | `simulated_build.ts`, `simulation_facts.ts`                                                                    |
| `simulation_facts.ts`        | What simulation states of each table it predicts, and its predicted key checks                                                                                                                                      | `simulated_build.ts`, `binding_lifecycle.ts`, `index.ts`                                                       |
| `stored_column_types.ts`     | A stored column's type against the type Malloy declares, both directions. A shared leaf (R8)                                                                                                                        | `run/`, `serve/`, `plan/materialize_compile.ts`, `serve_verdicts.ts`, `simulated_columns.ts`                   |
| `ducklake_column_types.ts`   | The type a DuckLake table stores for an untyped NULL and a UTC nanosecond timestamp, as DuckDB 1.5 stored them, and the SELECT that casts to it                                                                     | `run/` (builds, extracts, the DuckDB origin read), `index.ts`                                                  |
| `subselect.ts`               | `FROM (<select>) AS <alias>`, safe for any SELECT a build produces                                                                                                                                                  | `run/` (origin reads, builds, `warehouse_sql.ts`), `index.ts`, `simulation_facts.ts`, `stored_column_types.ts` |
| `sqlserver_subselect.ts`     | SQL Server's subselect: a `WITH` hoisted, its final statement one more CTE, since T-SQL refuses a `WITH` in a derived table                                                                                         | `subselect.ts`                                                                                                 |

### State, concurrency, persistence

The facade holds one package version's state: its plan lifecycle and its
binding lifecycle. Runs, their locks, the run store (run, ledger and claim
records) and the scheduler live in [`run/`](run/README.md); the binding
store is per facade and pinned once per query. Lock order is
[server-domain.md §2](../../../../../docs/design/server-domain.md#2-locks)
and `service/locks/`.

## Where to start reading

1. [`domain/vocabulary.ts`](domain/vocabulary.ts) and
   [`domain/binding.ts`](domain/binding.ts)
2. [`package_materialization.ts`](./package_materialization.ts)
3. [`plan_lifecycle.ts`](./plan_lifecycle.ts) and
   [`binding_lifecycle.ts`](./binding_lifecycle.ts)
4. [`index.ts`](./index.ts)
