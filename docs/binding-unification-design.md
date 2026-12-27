<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Binding unification: one decision, one delivery

> **Status: design, decided; built in part.** The rule it serves is in [bindings](design/bindings.md).
> On `main`: PR A, the binding store and its pin (#2540), and K-E, a generation for every build
> (#2770). M0 is on hold, and P1 to P4 are not built. This page sets the target for how a query
> finds the table that answers it, for stored tables and extracts alike, and the sequence of pull
> requests that gets there. The decisions it records are made. It has one open decision, marked
> **decision pending**, one open design question, and two placeholder PR names, marked
> **name pending**. Measurements are from `main` at `db925ddac`.
>
> **Paths.** A path that starts `extracts/`, `view_call.ts`, `model_serving.ts` or `package.ts` is
> under `packages/server/src/service/`. A path that starts `domain/`, `plan/`, `run/`, `serve/` or
> `text/`, or names a file at the module root (`plan_lifecycle.ts`), is under
> `packages/server/src/service/materialization/`.

## Goal and acceptance criteria

The materialization README
([`materialization/README.md`](../packages/server/src/service/materialization/README.md#shared-concepts-one-implementation-each))
lists the concepts the two mechanisms share, each with one place, and, separately, what differs per
mechanism. Six concepts below still have two implementations. They map onto the README like this:

| Row here | README today |
| --- | --- |
| 1. Binding delivery | Not a row. It becomes a **new** "Shared concepts" row when P2 lands. |
| 2. Declaration spans and chain walks | The second half of the "exact-view-call predicate and the view call's spans" row. Rows 2 and 3 split that row. |
| 3. The exact-view-call predicate's two targets | The first half of that same row. |
| 4. Build protocol and generations | A "Per-mechanism variations" row. It **moves** to "Shared concepts" when K-E lands; the physical write stays a per-mechanism variation. |
| 5. The plan | The "plan" row. |
| 6. Connection identity and address inputs | The "Connection identity" row. |

**Acceptance criteria.**

- Each of the six concepts has one implementation, owned by a named pull request in the sequence
  below.
- After the sequence, "Shared concepts, one implementation each" names one place for each of them,
  with row 1 added, row 4 moved in, and the split row rewritten as two rows.
- Where a concept cannot fully collapse, this page says why and which later step finishes it. Today
  that is row 2 (M-6, and the open design question below).

## Decided

| Id | Decision |
| --- | --- |
| Model | **Two mechanisms, one model.** A stored table is a cache that equals live and falls back to live. An extract is a copy that replaces its origin and is never live. Freshness consequence, outcome fallback and the correctness invariant stay per mechanism, by design. |
| M-1 | **One decision plus one delivery** (the architecture below). |
| K-A | Built tables, extract generations and refusals are all handles in one binding store. A built table's handle carries the reserved prefix `stored:`. |
| K-1 | Policy is grafted last: data binding (per version), then routing, then policy (per caller), then SQL generation. |
| M-3 | Relation-map entries are keyed by `source:` (walking extends) or `table:<conn>:<path>`, never by build hash. This governs the relation map only; Malloy's build manifest stays keyed by its BuildID (K-F). |
| M-4 | A `.sql()` that names an extract table keeps the per-statement rename, with a warning, for one release after P2. After that it is refused. |
| M-5 | Warehouse time-travel snapshots come later. DuckLake first. |
| M-6 | The `#(materialize)` served-copy rewrite is not retired yet: Malloy has no field-rebinding primitive. The relation map still delivers its table. Revisit after P1–P4. |
| K-B | A rollup falls back to its base unless `refuse`. |
| K-E | Stored tables get generation = build. This unifies the build protocol and generations. |
| K-F | Build-manifest substitution stays. The compiler-manifest legs do not move onto `virtual()`. |
| K-3 | Compiler-key filing joins the binding store in PR A. Build-run resolution goes in PR A2, after #2506. |

## The architecture: one decision, one delivery

```mermaid
flowchart LR
  subgraph decide["Decision: once, at the query pin"]
    S["Binding store<br/>one Resolution per handle:<br/>stored:…, extract generations,<br/>inputs, refusals"]
  end
  subgraph deliver["Delivery: once, at SQL generation"]
    M["Relation map<br/>source:… or table:conn:path<br/>to table, table@snapshot, live or refused"]
  end
  D["1. Data binding<br/>(per version)"] --> R["2. Routing<br/>(legs)"] --> P["3. Policy<br/>(per caller, K-1)"] --> G["4. SQL generation"]
  S --> D
  S --> M
  M --> G
```

**The decision: a binding store.**

- One store, resolved once at the query pin. The pin is the only place the clock is read.
- Every handle the query may read has one `Resolution`: bind (fresh or stale), live, or refused
  with a reason.
- Built tables (`stored:` handles), extract generations and refusals are all handles in it (K-A).
  Inputs join it in this design; today their verdicts are held apart ([bindings](design/bindings.md#two-kinds-of-binding)).
- Every reader reads the store: each leg, the extract path, the path report, `/status` and the
  inputs routes.

**PR A starts from `Snapshot`.** The README calls it "the binding pin": `Snapshot` in
`domain/binding.ts` (l.170–209) already holds stored `bindings` and their `entries`, the
`compilerKeys`, the bound `extracts`, and `refusing`. The store grows `Snapshot` into one
per-handle map; it does not sit beside it. What folds in:

| Today | Where | In the store |
| --- | --- | --- |
| The stored refusal set | `Snapshot.refusing` (`domain/binding.ts` l.199–208), with `RefusingTable` (l.212) | `refused` resolutions on `stored:` handles |
| The separate extract binding map | `Snapshot.extracts`, filled from `BindingLifecycle.extractEntries` (`binding_lifecycle.ts` l.389); the extract binder's own copy, `ExtractBinder.boundEntries` and `entriesAtLoad` (`extracts/extract_binding.ts` l.3410, l.3452) | extract-generation handles |
| The extract state machine | `ExtractBoundConnection.targetStates` (l.2452–2632), `generationOf` (l.1218–1332), `lastServed` (l.1396) | resolutions computed at the pin |
| Compiler-key filing | `Snapshot.compilerKeys` and `underCompilerKeys` (`domain/binding.ts` l.395–519) | joins the store (K-3); shrinks in P1 and P4 (below) |

**PR A's end state: an internal relation map.** At the query pin, Publisher builds the same map it
would hand Malloy: `source:` and `table:` keys, each to `table`, `table@snapshot`, `live` or
`refused`. Until M0 ships, a translator delivers the map's entries through today's paths:

- the filed build manifest (K-F);
- the served copy's re-root;
- `ExtractBoundConnection`.

The filed manifest also still carries the persistent structs the map cannot key (the
manifest-paths table below says which). Serving then has one decision; one map, delivered through
today's paths, plus the filed manifest for structs the map cannot key.

What the translator cannot express on today's paths:

- **`refused`.** The manifest has no refused entry. A stored refusal stays enforced by admission
  through `Snapshot.refusing`; an extract's `refused` is delivered through
  `ExtractBoundConnection`, as today.
- **Same-BuildID sources in conflict.** The manifest files one table per Malloy key. `filings`
  (`domain/binding.ts` l.414–433) gives a shared key to the first address in plan order that has a
  manifest entry, unless the key is an entry's own address or one the caller claimed (`claimed`).
  The routed leg's own table claims its key through `manifestUnderCompilerKey`
  (`model_serving.ts` l.2445).
  - **Not a conflict:** one same-SQL source bound and another live. Today's filing stays, since a
    stored table equals live (R4).
  - **A conflict:** two same-SQL sources bound to different tables, or one bound and one
    `refused`. **Decided: refuse.** The translator files the key for neither, and a routed run
    whose compile reads it, other than through its own answer's table, is refused with 409
    `SOURCE_REFUSED` (`load-table-key-conflict`) before any statement runs. A run that never reads
    the key is answered. This changes behaviour for queries that read a twin's table today
    (#2540, in 0.26.0).
  - **At a key that is a table's own address:** when one source of the build keeps the build's
    address, that address is the Malloy key. The address-keeper's own query reads its table, and
    a twin reached by the key reads it too, as today: a lookup cannot tell the two structs apart,
    and refusing it would refuse the address-keeper's own query.

When M0 lands, or under the pinned-patch fallback, P1 and P2 replace the translator's
map-to-manifest and map-to-connection legs with Malloy's proposed `relationBindings`; the manifest
leg for structs the map cannot key stays (K-F). Running the internal map in production first also
gives the proposed API real use before it is proposed upstream.

**The delivery: a relation map.**

- The pin turns the store into one host-supplied map, handed to Malloy at SQL generation.
- Each entry is one of `table`, `table@snapshot`, `live` or `refused`.
- Keys are `source:<sourceID>` (Malloy walks a source's extends to its ancestors) or
  `table:<connection>:<path>` (M-3). The map is never keyed by build hash, so two sources with the
  same SQL bind apart.
- A source two stored tables store (a table of each kind) has one `source:` entry in PR A's
  internal map: the first that binds, else the first that refuses, while each leg still picks its
  table by kind. Per-kind keys are deferred to P1, where the map is handed to Malloy.
- An extract's last-served generation, the fallback while a newer one is not in the destination
  yet, stays one per binding (one per `ExtractBoundConnection`), so a new binding starts with none.
- Where the interfaces match, nothing else changes: no model-text rewrite, no connection rewrite.
- The map never enters a content address, a BuildID or a compile key. Compiles are per interface;
  the map is per pin.

**The proposed Malloy API.** The map needs one Malloy proposal (M0) with three parts:

1. a `relationBindings` option at SQL generation, consulted before the build manifest and the
   `virtualMap`;
2. a dialect hook that renders a snapshot read;
3. source lineage (`extends` and the chain of ancestors) on every source, so a `source:` key
   reaches extensions.

Under the proposal, a `refused` entry would raise a Malloy error, which Publisher would map to 409
`SOURCE_REFUSED`. The build manifest stays (K-F): an entry pre-empts a manifest hit only where
Publisher binds that source.

**The build manifest after P1 (K-F).** Today `underCompilerKeys` files every manifest Publisher
hands a Malloy runtime: the serving legs (`serve/leg.ts`, `serve/view_variants.ts`,
`serve/rollup_variants.ts`, `model_serving.ts` l.2445–2455), the binding lifecycle
(`binding_lifecycle.ts` l.517, l.554), compiles in `package.ts` (l.2390, l.5463), build upstreams
(`run/build_upstreams.ts` l.185) and the simulated build (`simulated_build.ts` l.353).

| Manifest path | After P1 | After P4 |
| --- | --- | --- |
| Serving legs and the query pipeline | The map pre-empts the manifest where it keys the source. A filed manifest remains for persistent structs the map cannot key: a served run substitutes a bound table for any persistent struct by build ID wherever it is reached (a join at any depth, a `%{}` embed, the pipeline), even with no `sourceID`. | same |
| Read admission's build-ID lookup (`serve/admission_lookup.ts`, about l.336–346), which recomputes Malloy's build IDs over the filed manifest | Stays while the filed manifest stays | same |
| Build upstreams | Filed manifest, unchanged | A run-scoped map. No filed manifest. |
| Compiles in `package.ts` and the binding lifecycle's compile manifest | Filed manifest. A compile never gets the map (K-1). | same |
| The simulated build | Filed manifest | same |

So compiler-key filing **shrinks** in P1 and P4; it is not deleted. It survives for compiles and
the simulated build, where the manifest stays keyed by BuildID (K-F). Whether those paths can drop
it is a follow-up, outside this page's acceptance criteria.

**What the map cannot carry.** A table with a *different interface* from the source it replaces:

- a `#(materialize)` table, which stores computed dimensions and inlined joins as columns (M-6);
- a move onto another connection or dialect (an extract re-rooted from its warehouse onto
  DuckLake).

Those stay as declaration rewrites. Their table handle still arrives through the map.

## What doesn't need Malloy

These land without M0:

| Work | Kind | Why it needs no Malloy change |
| --- | --- | --- |
| PR A, with the internal relation map | Binding work (the decision half) | The map is built and translated inside Publisher. |
| A2 | Binding work | Build-run resolution is a store change. |
| K-E | Binding work | Generations are a run-store and instruction change. |
| Row 5, the plan | Independent of M0, not binding work | A planning change in the load worker. |
| Row 6, addressing | Independent of M0, not binding work | An address-scheme change. It also waits on its decision (**decision pending**) and a breaking minor. |

The savings of the decision half are not measured here: PR A's state machine (about 400 lines)
moves into the store rather than being deleted. The delivery half (rows 1–3, P1 and P2) waits for
M0 or the pinned patch. Because PR A already speaks the map, P1 and P2 replace the translator's
legs rather than redesign serving.

## The sequence

| PR | What it does | Rows it deletes | Depends on |
| --- | --- | --- | --- |
| **PR A** | The binding store, grown from `Snapshot`: one `Resolution` per handle at the pin. Built tables (`stored:`), extract generations and refusals become handles. The extract state machine (`targetStates`, `generationOf`, `lastServed`) and compiler-key filing (K-3) move into it. Ends with the internal relation map: the pin builds the map Malloy would take, and a translator delivers it through today's paths (manifest, served-copy re-root, `ExtractBoundConnection`). | none alone; prepares 1, 3 | K-1 (#2518) |
| **A2** | Build-run resolution joins the store. | none; prepares P4 | #2506, PR A |
| **K-E** | Stored tables get generation = build. Design: [stored generations](design/stored-generations.md). | 4 | #2506, A2 |
| **M0** | The upstream Malloy proposal: `relationBindings`, snapshot reads, source lineage. **On hold.** The fallback is a pinned patch of Malloy, used only if P1 is ready before upstream ships, and dropped at the first release that ships it. | none | none |
| **P1** | Persisted objects and served-copy bindings: the pin emits the relation map. Persisted views, queries and rollup tables, and the served copy's table, arrive through it. `source:` keys replace compiler-key filing on the serving path. The three-way manifest / held `virtualMap` / decline branch goes. | 1 (stored half) | PR A; M0 or the patch |
| **P2** | Extracts with snapshots: `table:` entries at a DuckLake snapshot replace `ExtractBoundConnection`'s rewriting. The view-call target moves onto the shared one. The named-query and query-shaped-source re-roots move onto the shared span reader. `.sql()` per M-4. | 1 (extract half, except the `.sql()` rename), 2 (span half, partial), 3 | P1; M0's snapshot reads |
| **P3** | `#@ persist` query sources served from a `source:` entry, with no served copy. Held reads become entries. | none; shrinks row 2's remainder | P1 |
| **P4** | Build runs read a run-scoped map. A strict upstream is a `refused` entry with a code. | none | P1, A2 |
| **Plan** (name pending) | Plan extracts in two steps (row 5). Not part of the binding work. | 5 | none |
| **Address** (name pending) | One address scheme (row 6). Breaking minor only. | 6 | **decision pending** |
| Later | M-4's refusal, one release after P2, deletes `extracts/extract_rename.ts`. M-5: warehouse snapshots. M-6: revisit the served copy after P1–P4. The chain-walk question below. | 1 (the `.sql()` rename remainder, per M-4); 2 (the rest, if M-6 and the chain-walk question allow) | P2; M-6 |

## The six rows

Line counts are measured (`wc -l`, or the line range named). "After" is the single implementation.

| # | Row | Duplicated today | The single implementation after | PR that deletes the second | Dependency |
| --- | --- | --- | --- | --- | --- |
| 1 | **Binding delivery** | Stored: the served copy re-roots the author's declaration text onto the stored table (`serve/served_copy*.ts`, 10 files, 8,424 lines); its table reaches the compile through a `virtualMap` (`serve/bindings.ts`, 80) and compiler-key filing (`domain/binding.ts` l.395–519, about 125). Extract: `ExtractBoundConnection` rewrites every SQL statement as it runs (`extracts/extract_binding.ts` l.1389–3049, 1,661 lines; `admit` l.2307–2451, `moved` l.1988–2013, `recheck` l.2671–2679; `extracts/extract_rename.ts`, 157). | One relation map, built from the binding store at the pin, handed to Malloy at SQL generation. No SQL is rewritten after Malloy emits it. | **P1** (the stored half: `virtualMap` delivery, the serving path's compiler-key filing and the three-way branch go) and **P2** (the extract half: `admit`, `moved`, `recheck` and the per-statement rename of `.table()` reads go). The `.sql()` rename goes one release later (M-4). | M0 (on hold) or the pinned patch. M-6: the served copy's text survives for `#(materialize)`; only its table handle moves to the map. M-4. |
| 2 | **Declaration spans and chain walks** | Lexer tokens: `text/declaration_text.ts` (820; `declarationSpans` l.42–135, `declaredBaseName` l.383–403, with helpers) and the served copy's ancestor walk, `text/kept_ancestors.ts` (774). Parse tree: `extracts/extract_scan.ts` (3,820), a pre-compile pass: `rerootOf` l.2457–2503, `rerootedText` l.2505–2540, `derivesFrom` l.2405–2427, and the walk in `declarationsOf` (`visit`, about l.2797–2850), which writes the text that is then compiled (l.3112) and fills `ExtractDeclaration.ancestors`, which `extracts/extract_name.ts` hashes into the extract's address. | **One span reader (partial), two chain walks.** Spans: the named-query re-root (`sqExpr`) and the query-shaped-source re-root (`queryNode`, read with `throughIncludes`) move onto `declarationSpans`: the non-view branches of `rerootOf`, about 30 lines. The view-target re-root (an insert at `statementEnd`, a statement boundary, in the same function) and `rerootedText`'s canonical token rebuild, which writes a chained extract's compile text, stay on the parse tree. Chain walks: both stay. | **P2**, for the span half only, under one rule: every `ExtractDeclaration.reroot` edit (start, end, text), and so the re-rooted files readers compile (the scan's per-file `rewrites`, `extracts/extract_scan.ts` l.3591–3596; `rerootedFiles`, `extracts/extract_binding.ts` l.5481–5495 and l.5865–5909), stays byte-identical across the goldens. No address moves either way: an extract's address hashes its `queryText` and its ancestors' canonical text, not the `reroot` edit. The chain walks are not collapsed by any PR in this sequence. | M0 (the span move ships with P2). M-6: the served copy's text walk (`kept_ancestors.ts`) lasts as long as the served copy rewrites text. The open chain-walk question below. |
| 3 | **The exact-view-call predicate's two targets** | One predicate, `view_call.ts` (134), with two targets. The view leg matches by the called source's sourceID and the persisted view's plan (`serve/view_variants.ts` l.244–257). An extract's view target matches by IR `location` (`extracts/extract_reroot_query.ts` l.91–112, with `isAt` in `view_call.ts` l.48–60). | One target: the binding store's view handle, matched by the called source's sourceID and the view name. Each mechanism keeps its own outcome (decline vs re-root or 400). | **P2**: the IR-location target and `isAt` go. | PR A (extract view targets are handles in the store); M0 (P2 depends on it). |
| 4 | **Build protocol and generations** | Stored, no generation: staging and swap (`run/database_build_strategy.ts`, 630), the ownership mark (`run/table_ownership.ts`, 620), the committer (`run/manifest_committer.ts`, 789), the ledger (`domain/table_ledger.ts`, 185). Extract, write-once generations: the claim, write-once check and tagged commit (`run/extract_catalog.ts`, 768), the builds (`run/extract_build.ts`, 725), the generation rules (`domain/extract_generation.ts`, 561), the instruction's required generation (`domain/extract_instructions.ts`, 311). | One build-generation concept: every build commits a generation (a stored table's is its build), recorded once, with one meaning for the instruction's `generation` and the manifest entry's `generation`: which build wrote the table, counted per built address. `appliedGeneration` is a different number: the binding record's generation, which is the serving generation (v1's `servingGeneration`), counted per version, never an entry's build generation ([stored generations §2](design/stored-generations.md#2-the-two-generations)). The row moves to "Shared concepts". The physical write stays a per-mechanism variation (swap onto a stable name vs write-once `<address>__g<N>`); a stored table takes no `__g<N>` name and no destination. | **K-E** | #2506 (one run walk, a top-level generation); A2. |
| 5 | **The plan** | `PlanLifecycle` (`plan_lifecycle.ts`, 979) holds the `PackagePlan` and the planned extracts side by side (`extract_plan_state.ts`, 85), joined by `plan/extract_plan.ts` (133). Extracts are planned after the worker, with origin I/O (`ExtractBinder.planExtracts`, `extracts/extract_binding.ts` l.5570–5730). `getExtractPlan` still serves: defined in `package_materialization.ts` (l.312), `package.ts` (l.3208) and the host port (`host.ts` l.112); called in `run/materialization_service.ts` (l.328, 392, 1138, 1986, 2391, 2975), `package.ts` (l.3251) and two conformance test helpers (`src/test_helpers/conformance/extract_runner.ts`, `package_runner.ts`). | Plan extracts in two steps. Step one, the declared plan, in the load worker inside the `PackagePlan`: address, target, kind, reads, freshness and incremental rule, from the declaration and connection config, with no origin I/O. Step two, the origin facts after (describe, dialect, encoding, origin findings), under the bound the extract plan state applies today. `getExtractPlan` goes; callers read `getBuildPlan()`. | **Plan** (name pending), its own PR. Not covered by the binding work. | None. To confirm in that PR: every connection identity the address folds resolves in the worker. |
| 6 | **Connection identity and address inputs** | Stored: `plan/addressing.ts` (944), `computeSourceEntityId` l.313–357 folds the connection digest (fingerprint-aware) with the compiled SQL, the table fold and upstream schemas. Extract: `extracts/extract_name.ts` (114) hashes the Malloy text, `into=`, environment, package and each read connection's identity from `extracts/extract_connection_identity.ts` (579). | **Recommended:** the extract scheme for both: Malloy text plus connection identity. A Malloy upgrade alone then re-addresses nothing. | **Address** (name pending), in a breaking minor only. | **Decided** (addressing D15, D24; the 0.28.0 address flip, [addressing-design.md](addressing-design.md)). Unifying re-addresses every table of one kind, so all of them rebuild once. Under the recommendation that is every stored table. The trade: a Malloy change to emitted SQL no longer re-addresses a stored table, so equals-live rests on R4 and a deliberate scheme bump. |

## Open design question: one chain walk

The two chain walks stay two in this sequence. A compiled source lineage (M0's) cannot simply
replace the extract walk, because `extracts/extract_scan.ts` is a pre-compile pass: its walk
produces the text that is compiled, and its `ancestors` feed the extract's address. It is also
wider than lineage: it covers joins, query heads, selective-import renames, connections, givens and
gate kinds. A design that merges the two walks must answer:

1. **Order.** How a compiled model could exist before the compile it feeds.
2. **Coverage.** How joins and named references, not only extends, are covered.
3. **Addresses.** How existing extract addresses are kept, or re-addressed once (a breaking minor),
   since `ancestors` is hashed into each chained extract's address.

Until it is answered, row 2's "after" is one span reader (partial) and two chain walks.

## Stays per mechanism, by design

These are mechanism, not duplication. No PR here removes them.

- **Freshness consequence.** Past its bound, a stored table falls back per `freshness.fallback`; an
  extract's readers are refused.
- **Outcome fallback.** A stored table this deployment cannot build is answered live; an extract
  answers 409.
- **Correctness invariant.** Stored equals live (R4); an extract equals its origin at `dataAsOf`.
- **Rollups.** A rollup falls back to its base unless `refuse` (K-B).
- **The physical write.** Swap onto a stable name vs a write-once generation, and the retention and
  reclaim that follow from it. This stays in "Per-mechanism variations" after row 4 moves.
- **Where a table lives.** The `database` tier vs the `extract` tier.
- **The view-call outcome.** The view leg declines a refinement; an extract re-roots it or refuses
  it with 400.
- **The extract's connection move.** Re-rooting a declaration from its warehouse onto DuckLake is
  a different connection and dialect, so it stays a text rewrite.
- **The extract stand-in.** Readers of an extract compile against its predicted interface.
- **`timezone:`.** An extract refuses a query's `timezone:`, since its values were computed at build.

## Done when

- Each PR's description names the concept (row 1–6 here) it deletes the second implementation of,
  and the README row it changes.
- The same PR edits the README to match:
  - **P2** (with P1) adds a "Binding delivery" row to "Shared concepts", naming the relation map.
  - **P2** splits the exact-view-call row into two: the predicate and its one target (row 3), and
    the spans and chain walks (row 2), which names what remains and its dependency.
  - **K-E** moves "Build protocol and generations" from "Per-mechanism variations" to "Shared
    concepts", and leaves the physical write as a per-mechanism variation.
  - **Plan** and **Address** rewrite the "plan" and "Connection identity" rows to one place.
  - Each also corrects the glossary entry it touches ("Re-root", "Binding").
- A concept that only partly collapses (row 2) says what remains and which step or open question
  finishes it.
- The initiative is done when no row of "Shared concepts" names two implementations, except the
  remainder this page names with its dependency (row 2: M-6 and the chain-walk question).

## What `extract_binding.ts` keeps and what goes

The file is 6,117 lines today. Estimates are order of magnitude.

| Part | Lines today | Fate | PR |
| --- | --- | --- | --- |
| The declaration scan, its describes and load outcomes (`ExtractBinder.scan`, `deriveGenerated`, `describeHandWritten`, `describeAtOrigin` and kin, l.4114–5022) | about 900 | **Keeps** | — |
| Package-file hashing for the address (l.1013–1132) | about 120 | **Keeps** | — |
| Manifest-entry parsing (`ExtractManifestEntry`, l.1174–1217) | about 45 | **Keeps** | — |
| Incremental rules (`plannedIncremental`, `incrementalRefusal`, l.448–641) | about 195 | **Keeps** | — |
| The stand-in schema for compiles (`readTableSchemas`, `targetSchema`, `predict`, l.1821–2210; `moved` sits inside this range and is counted below) | about 363 (389 with `moved`) | **Keeps**, as the interface readers compile against | — |
| The session and scope check (`destinationConnection`, `checkTables`) | about 60 | **Keeps** | — |
| The declaration re-root onto DuckLake (`rerootedText`, `rerootedFiles`) | about 140 | **Keeps** (a connection move) | — |
| The state machine (`targetStates` l.2452–2632, `generationOf` l.1218–1332, state branches of `statuses`, `lastServed`) | about 400 | **Moves** into the binding store | PR A |
| The per-statement rewrite (`admit`, `moved`, `recheck`, `asWritten`, `namedAsWritten`, `runSQL`'s admission) | about 300 | **Goes** | P2 |
| Generation confirmation per statement (`generationFacts`, `snapshotsChangingTables`, `snapshotTags`, `extractFacts`, l.2787–2949) | about 160 | **Goes**: the snapshot is resolved once at the pin | P2 |
| `.sql()` rename (`moveSql`, l.2272–2306) | about 35 | **Goes** one release after P2 (M-4) | Later |
| `planExtracts` (l.5570–5730) | about 160 | **Splits**: the declared half moves to the worker | Plan |

Outside the file, P2 also deletes the chained-extract build rename (`run/extract_build.ts`,
`buildChained`, l.639–725, about 87 lines), the IR-location view target, and about 30 lines of
parse-tree span finding in `extracts/extract_scan.ts`. The later M-4 step deletes
`extracts/extract_rename.ts` (157).

**Net for the file:** about −900 lines (−400 moved by PR A, −460 by P2, −35 later), plus the
`planExtracts` split. What remains is the scan, the interface and the connection move.

## Risks

| Risk | Guard |
| --- | --- |
| Before M0, two sources share a BuildID and the map resolves them in conflict (different tables, or one refused), so the filed manifest would serve one source's table for the other. | The translator never files a shared key across a conflict (different tables, or one refused), and a run that reads it is refused; a spec covers two same-SQL sources bound to different tables, and one bound with one refused. One case stays as today: at a key that is one table's own address, a twin reached by the key reads that table, since a lookup cannot tell it from the address-keeper's own query, which a spec pins as answered. |
| The map leaks into an address, a BuildID or a compile key, so tables rebuild or compiles miss. | A spec beside `inputs/check_moves_no_address.spec.ts` for every built kind. |
| P2's span move changes what readers compile. | A spec that every `ExtractDeclaration.reroot` edit, and the `rerootedFiles` output built from it, is byte-identical across the goldens before and after. |
| A leg treats "bound" as "may answer", bypassing admission. | `admitRead` call sites stay; a spec asserts every leg answer passes admission. |
| A generation resolved anywhere but the pin. | The extract path reads only the store's resolution. |
| A snapshot entry on a dialect with no time travel. | Refused at plan or bind, never discovered at query time (M-5 keeps it DuckLake-only). |
| The pinned Malloy patch drifts on every Malloy bump. | Used only if P1 is ready before upstream ships; dropped at the first release that ships M0. |
| SQL goldens move as each kind switches. | Re-baselined once, in the PR that switches that kind. |
