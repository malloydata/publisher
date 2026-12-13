# Materialization

Builds the tables a package's declarations ask for and answers queries from
them. Two mechanisms do that over one set of concepts: a **stored table**
(`#@ persist`, `#(materialize)`, `#(rollup)`, persisted views and named
queries), answered when, and only when, the answer equals live; and an
**extract** (`#(extract)`), a copy that replaces its origin and never answers
live. The contract is [`docs/materialization.md`](../../../../../docs/materialization.md)
for stored tables and [`docs/extracts.md`](../../../../../docs/extracts.md)
for extracts. This file is the domain model of record and the map.

## The domain model

**Mechanism** is one of `stored` or `extract`.

- **Stored:** a cache in the source's own warehouse. It must equal live (R4
  checks it). A declaration it cannot build is answered live. A table serves
  within its bound (`freshness.max`, or twice its window), marked stale past
  its window; past the bound its source falls back per its
  `freshness.fallback` (`live`, the default, answers live over a bound
  upstream; `refuse` answers 409 `SOURCE_REFUSED`).
- **Extract:** a copy in a managed DuckLake catalog that replaces its origin.
  It never answers live.

**Tier** is where a table lives: `database` (the source's own warehouse, the
only place a stored table builds) or `extract` (an extract's catalog). It is
one word on every wire field and metric label (`domain/vocabulary.ts`).

### Shared concepts, one implementation each

| Concept                                                     | One place                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The declaration reader (every route, `#(extract)` included) | `service/annotation_reader.ts` (`declaresRoute`, `sigilLineOpens`, over Malloy's route reader), with `plan/declaration.ts` reading what a declaration says; the ratchet counts every other tag parse or route regex, in materialization and `service/extracts` alike. A misspelled `#(extract)` is a materialization near miss, which fails the load                                                                                                                                                                   |
| Ownership: whether a source stores a table                  | `plan/declaration.ts` (`tableOwnerOf`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Query shape                                                 | the compiler's answer (`domain/query_shaped.ts`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Placement (`name=`, the nested form winning)                | `plan/declaration.ts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| The plan                                                    | one accessor, `getBuildPlan()`: stored entries and extracts in one plan (an extract's entry carries `extract`), joined by `plan/extract_plan.ts`. Code that must not see extracts says so, with `getBuildPlan({ mechanism: "stored" })`. `PlanLifecycle` still holds the `PackagePlan` (stored tables) and the planned extracts side by side, since `PackagePlan` crosses the load worker before extracts are planned (that planning needs origin I/O), and `getExtractPlan` still serves an extract's planning detail |
| Connection identity                                         | not unified: a stored address folds the connection's digest, an extract address the connection's identity (`service/extracts/extract_connection_identity.ts`). One function for both would move every stored address or every extract address                                                                                                                                                                                                                                                                          |
| The binding pin                                             | `Snapshot` holds stored bindings and extract generations, pinned once per query                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| The exact-view-call predicate and the view call's spans     | `service/view_call.ts`, with two targets (the view leg's persisted view by sourceID, an extract's view by its IR location); each keeps its own outcome. The declaration spans and chain walks themselves are still two: the served copy's over lexer tokens (`text/declaration_text.ts`), the extract re-root's over the parse tree (`service/extracts/extract_scan.ts`)                                                                                                                                               |
| Lossless widening                                           | one rule, `domain/lossless_widening.ts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| The watermark and lookback rule                             | one module, `domain/watermark.ts`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| Build telemetry                                             | `publisher_materialization_build_total` and its duration and read-cost series, `kind="extract"` among the kinds                                                                                                                                                                                                                                                                                                                                                                                                        |
| The refusal record                                          | `RefusedSource` (`domain/types.ts`, keyed by `plan/refusal_key.ts`), its `tier` saying which mechanism refused                                                                                                                                                                                                                                                                                                                                                                                                         |
| Gate policy                                                 | `domain/gate_policy.ts`, with a row for extracts; a gate refusal's name is `domain/gate_refusal.ts`'s                                                                                                                                                                                                                                                                                                                                                                                                                  |

### Per-mechanism variations

Each concept above is one implementation. What differs between the two
mechanisms is written down here, and nowhere left implicit.

| Concept                        | Stored                                                                                                                                                                    | Extract                                                                                                                                                                                                          |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Address inputs                 | the connection digest, the compiled SQL, the table fold and the upstream schemas; the same in every package that compiles it                                              | the extract query's Malloy text and the definitions it reads, `into=`, the environment and package, and each read connection's identity; never the emitted SQL, so a Malloy upgrade alone does not re-address it |
| Build protocol and generations | pre-build key checks, a staging table, the contract capture, a swap onto a stable name, the ownership mark, the post-build key checks, the ledger; no generation          | a claim on the per-address head row, a write-once generation `<address>__g<N>`, the origin findings checked in the transaction, a tagged commit; the echoed manifest entry is the binding                        |
| Freshness consequence          | `window` passed means stale: within the bound (`max`, or twice the window) the table serves, marked stale; past it `live` (the default) answers live and `refuse` refuses | the same bound; past it readers are refused (`SOURCE_REFUSED`, `load-table-expired`)                                                                                                                             |
| Outcome fallback               | a valid declaration this deployment cannot build is refused alone and answered live                                                                                       | refused alone, and readers are answered 409                                                                                                                                                                      |
| Correctness invariant          | equals live (R4)                                                                                                                                                          | equals the origin at its `dataAsOf`, under its declared comparisons                                                                                                                                              |

### Principles

- **P1, text only.** A model is read and served through Malloy text, never by
  grafting `_modelDef`. This covers how a model is read and served. An
  extract build moves data at the SQL level by design. Its binder's IR reads
  go through `governance/ir`. Two ratchets hold it: an IR object is read
  (`_modelDef`, `_query`, `_sourceDef`, `_explore`) only there, and a
  compiled query or source is walked (`.pipeline`, `.structRef`, read or
  destructured) only there or in `reads/`, today's other walks frozen by
  file. A compiled `.fields` is not counted, since the word names too many
  other lists.
- **P3, the outcome rule.** A malformed declaration fails the load. A valid
  one that cannot be served is refused alone and answered by its mechanism's
  fallback: stored answers live, extract answers 409. A skip is a reason in
  the path report. Two named exceptions remain: an extract's origin-state hold
  (a bound generation keeps serving, with a warning) and the `storage=`
  rewrite's load failure.
- **P4, caller-dependent values are computed at read.** It has one named
  exception: an extract refuses a query's `timezone:` (400), since its
  zone-dependent values were computed when it was built.
- **P7, served equals live, with bindings content-addressed.** A stored
  table equals live, which the R4 harness proves. An extract's invariant is stated: it
  equals its origin at `dataAsOf` under its declared comparisons, which the
  extract conformance harness proves on DuckDB and Postgres origins against
  goldens (`tests/component/r4/extract_conformance.component.spec.ts`).

## Layers

Six layers, one direction. An arrow is "may import", type-only imports
included. `plan/`, `run/` and `serve/` are siblings over the pure layers
and never import one another; only the facade composes them. Outside this
directory, code imports only `index.ts` and `domain/`. That includes
`service/extracts`, which holds the extract scan, plan, bind and re-root,
with one exception R10 names: `service/extracts` also imports the
declaration reader, `plan/declaration.ts` (the extract scan and the
`storage=` rewrite read a declaration with it, and R10 admits only these
names: `readRoute`, `declares`, `storageOf` and `placedNameOf`). Through `index.ts` it would be an import
cycle: `index.ts` loads modules that load `service/extracts`, which would
then read `index.ts` before it has initialized. In the other direction,
this module reaches `service/extracts` only through an allowlisted set of
modules. Rule R12 checks both directions.

```mermaid
flowchart BT
  subgraph pure["Pure: no I/O, logger, metrics, config or clock"]
    D["domain/<br/>the vocabulary and its rules"]
    T["text/<br/>Malloy text in and out"]
    X["reads/<br/>what an expression reads"]
  end
  IR["governance/ir<br/>the one reader of Malloy's IR"]
  P["plan/<br/>declarations to table plans;<br/>compiles, never runs"]
  R["run/<br/>builds, commit, reclaim"]
  S["serve/<br/>bind, legs, verdicts, path report"]
  F["index.ts and the package facade"]
  G["governance<br/>gates, govern()"]
  Q["query pipeline<br/>ModelServing, query_router"]
  T --> D
  T --> IR
  X --> D
  X --> IR
  P --> T
  P --> D
  P --> IR
  R --> T
  R --> D
  S --> T
  S --> D
  S --> X
  S --> G
  F --> P
  F --> R
  F --> S
  F --> D
  Q --> F
  Q --> G
```

The rules are checked mechanically: rows R5 to R11, H5 and H7 of the
import-direction lint (`eslint.config.mjs`), the module-header and
history-comment rules H1 and H2, `layer_rules.spec.ts` (H3: each README
lists its directory's modules; H4: every export has an importer; and five
ratchets), and the rule specs beside it (`*_rule.spec.ts`): among them, no
log call carries an error's text (`never_log_rule.spec.ts`), and the facade's
public surface is listed (`facade_surface.spec.ts`), so a member added or
removed is a reviewed change; that list has grown, and nothing makes it
shrink. Each of the others starts from the violations the tree had when it
was added, listed with the step that removes it in
`packages/server/materialization_allowlists.mjs`, and only shrinks. The
import rules are enforced, not yet fully true: `run/run_plan.ts` is the one
door from `run/` into `plan/`, and the edges from outside the module that
still bypass `index.ts` are listed there too.

| Directory                     | Holds                                                     |
| ----------------------------- | --------------------------------------------------------- |
| [`domain/`](domain/README.md) | The types and pure rules two layers share                 |
| [`text/`](text/README.md)     | Malloy text: the lexer, readers, edits and the source map |
| [`reads/`](reads/README.md)   | What a compiled expression reads: gates, results, strings |
| [`plan/`](plan/README.md)     | Declarations to table plans, refusals and omissions       |
| [`run/`](run/README.md)       | Builds, the run's commit, reclaim, the scheduler          |
| [`serve/`](serve/README.md)   | Bindings, the serving legs, verdicts, the path report     |

## Modules here

| Module                       | Responsibility                                                                                                                                                                                                                                                                                    | Read by                                                        |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `freshness_status.ts`        | Each stored table's freshness as status reports it: window and origin, state, next due, last skip reason                                                                                                                                                                                          | the facade                                                     |
| `index.ts`                   | The module's one public entry                                                                                                                                                                                                                                                                     | callers outside the module, as their edges leave the allowlist |
| `package_materialization.ts` | The package facade: one package version's materialization and host ownership, composing the four modules below for `Package` and `Environment`. Its public surface is wide (one accessor or warning list per method, mostly) and listed in `facade_surface.spec.ts`                               | `package.ts`, `environment.ts`                                 |
| `plan_lifecycle.ts`          | The facade's build plan over its life: load, stale, re-derive, wait until current; and the package's extracts beside it, joined into the one plan a host reads                                                                                                                                    | the facade                                                     |
| `extract_plan_state.ts`      | The package's extract plan (`PlannedExtract`) as its loads make it, each planning bounded so a slow origin leaves the plan pending, never empty                                                                                                                                                   | `plan_lifecycle.ts`                                            |
| `binding_lifecycle.ts`       | The facade's binding over its life: bind, commit, the lapse at a freshness edge, the unread retries, the rebind after a failed stored read, the carried-table hold, contract verdicts. Its column reads go through one observed-columns source (the warehouse, or a simulated build's prediction) | the facade                                                     |
| `serve_verdicts.ts`          | The facade's serve verdicts, the preview, and the path report's catalog                                                                                                                                                                                                                           | the facade                                                     |
| `package_warnings.ts`        | The package warnings and publish rejections materialization raises, as pure functions                                                                                                                                                                                                             | the facade                                                     |
| `materialization_summary.ts` | One row per materialized item (refusals, failures, bound tables and serve verdicts joined), and the `/status` digest cut from it, as pure functions                                                                                                                                               | the facade, `compile_source.ts`                                |
| `host.ts`                    | What the module needs from the rest of the server, as interfaces it owns (the host port)                                                                                                                                                                                                          | the service, the facade                                        |
| `simulated_build.ts`         | Simulated materialization's build: a run taken up to execution (plan, instructions, build SQL, predicted columns, contract, manifest entry) with nothing written                                                                                                                                  | `environment.ts`, through `index.ts`                           |
| `simulated_columns.ts`       | The columns, collations and contract a simulated table is predicted to hold, from the build's stored-type rules                                                                                                                                                                                   | `simulated_build.ts`                                           |
| `simulation_facts.ts`        | What simulation states of each table it predicts (basis, method, band) and its predicted key checks                                                                                                                                                                                               | `simulated_build.ts`                                           |
| `stored_column_types.ts`     | A stored column's type against the type Malloy declares, both directions                                                                                                                                                                                                                          | the database build, the served copy                            |
| `subselect.ts`               | `FROM (<select>) AS <alias>`, safe for any SELECT a build produces                                                                                                                                                                                                                                | `stored_column_types.ts`, the build session                    |
| `sqlserver_subselect.ts`     | SQL Server's subselect: a `WITH` hoisted, its final statement one more CTE, since T-SQL refuses a `WITH` in a derived table                                                                                                                                                                       | `subselect.ts`                                                 |

## Glossary

| Term               | Meaning                                                                                                                                                                                                                                                                                                                               |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Declaration        | What an author wrote on one source to ask for a table                                                                                                                                                                                                                                                                                 |
| Mechanism          | How a declaration is answered: `stored` (a cache that equals live and falls back to it) or `extract` (a copy that replaces its origin, never live)                                                                                                                                                                                    |
| Tier               | Where a table lives: `database` (the source's own warehouse), the only tier a stored table builds in; or `extract` (an extract's copy, in a managed DuckLake catalog through a storage destination over it)                                                                                                                           |
| Kind               | What a table holds: `persist` (an earlier release's `#@ persist` source, now read as `materialize`), `materialize`, `pair`, `rollup`, `view` (a persisted view's or named query's table); `query` names a named query's table where a binding, a metric or the wire needs the two apart                                               |
| Address            | A table's identity, of two kinds. A stored table's is its content address (`sourceEntityId`) and its connection; Malloy's own key for it, where that differs, is the compiler key, and a physical name is never part of it. An extract's is `<target>__x<16 hex>`, also its `sourceEntityId` and the prefix of its generations' names |
| Refusal            | Plan decided not to build a declaration (wire: `refusedSources`)                                                                                                                                                                                                                                                                      |
| Omission           | Plan could not plan a declaration or file: it did not compile (wire: `omittedSources`, `omittedFiles`)                                                                                                                                                                                                                                |
| Run manifest       | What a run committed. "Manifest" alone is not used                                                                                                                                                                                                                                                                                    |
| Manifest entry     | What a run committed about one table; the wire type                                                                                                                                                                                                                                                                                   |
| Compiler manifest  | Malloy's `BuildManifest`, what a compile reads stored tables through                                                                                                                                                                                                                                                                  |
| Binding            | One table as serving sees it: a stored table, or an extract's bound generation; a query pins every binding once (`Snapshot`)                                                                                                                                                                                                          |
| Leg                | A way to answer from stored tables: `view`, `query`, `rollup` or `served`                                                                                                                                                                                                                                                             |
| Served copy        | The `served` leg: the author's source re-rooted on its stored table, gates and all                                                                                                                                                                                                                                                    |
| Re-root            | The text rewrite that points a source at its stored table or its extract's generation: two span finders and chain walks (lexer and parse tree), one exact-view-call predicate                                                                                                                                                         |
| Leg decline        | A leg that does not answer one query; public form: the path report's `SkipReason`                                                                                                                                                                                                                                                     |
| Source decline     | A planned table not served for a source; public form: a serve verdict and a package warning                                                                                                                                                                                                                                           |
| Keeps gates        | A table, read, still enforces its source's gates, which `govern()` proves                                                                                                                                                                                                                                                             |
| Run store          | The catalog database's run, ledger and claim records                                                                                                                                                                                                                                                                                  |
| Package plan       | A package's plan as plain data (`PackagePlan`): the one shape that crosses the load worker; the plan lifecycle holds the planned extracts beside it                                                                                                                                                                                   |
| Run plan           | The run's compiled view of the package plan (`RunPlan`): its build data beside each table's live source, the connections and the key-check compilers                                                                                                                                                                                  |
| Physical table     | A name in a place (a connection or a destination), compared by the keys of `domain/physical_table.ts`, each named for what it is safe for                                                                                                                                                                                             |
| Table record       | A built table as a run records it: name as written, connection, destination (`TableRecord`)                                                                                                                                                                                                                                           |
| Table ledger       | Who may drop a table a run built, over time: the rename rule and the drop rule, each keeping on doubt (`domain/table_ledger.ts`)                                                                                                                                                                                                      |
| Kept table         | A table a run replaced and Publisher keeps, with its reason, listed on the run record and as a package warning                                                                                                                                                                                                                        |
| Host-owned version | A version a host has bound or built: it never binds this server's own run store again. Held on the version's facade                                                                                                                                                                                                                   |
| Admission          | Whether an answer read from stored tables is used, one pure decision (`admitRead`, `domain/admission.ts`)                                                                                                                                                                                                                             |
| Read facts         | What admission judges a stored answer by (`ReadFacts`): the row scope, the caller's filters, the result's order, the gates, the collation probes' answers                                                                                                                                                                             |
