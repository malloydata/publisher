<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Binding unification: one decision, one delivery

> **Status: design, decided; nothing here ships yet.** This page sets the target for how a query
> finds the table that answers it, for stored tables and extracts alike, and the sequence of pull
> requests that gets there. The decisions it records are made. The one open decision is marked
> **decision pending: Kyle**. Measurements are from `main` at `db925ddac`; paths are under
> `packages/server/src/service/`.

## Goal and acceptance criteria

The materialization README
([`materialization/README.md`](../packages/server/src/service/materialization/README.md#shared-concepts-one-implementation-each))
lists the concepts the two mechanisms share, each with one place. Six of its rows still have two
implementations.

**Acceptance criteria.** Every row of "Shared concepts, one implementation each" that still has two
implementations becomes one. Each is owned by a named pull request in the sequence below. Where a
row cannot fully collapse, this page says why and which later step finishes it.

## Decided

| Id | Decision |
| --- | --- |
| Model | **Two mechanisms, one model.** A stored table is a cache that equals live and falls back to live. An extract is a copy that replaces its origin and is never live. Freshness consequence, outcome fallback and the correctness invariant stay per mechanism, by design. |
| M-1 | **One decision plus one delivery** (the architecture below). |
| K-A | Built tables, extract generations and refusals are all handles in one binding store. A built table's handle carries the reserved prefix `stored:`. |
| K-1 | Policy is grafted last: data binding (per version), then routing, then policy (per caller), then SQL generation. |
| M-3 | Relation-map entries are keyed by `source:` (walking extends) or `table:<conn>:<path>`. Never by build hash. |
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
    M["Relation map<br/>source:… or table:conn:path<br/>to table | table@snapshot | live | refused"]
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
  The extract state machine, the stored refusal set and the separate extract binding map fold into
  it.
- Every reader reads the store: each leg, the extract path, the path report, `/status` and the
  inputs routes.

**The delivery: a relation map.**

- The pin turns the store into one host-supplied map, handed to Malloy at SQL generation.
- Each entry is one of `table`, `table@snapshot`, `live` or `refused`.
- Keys are `source:<sourceID>` (Malloy walks a source's extends to its ancestors) or
  `table:<connection>:<path>` (M-3). Publisher never keys by build hash, so two sources with the
  same SQL bind apart.
- Where the interfaces match, nothing else changes: no model-text rewrite, no connection rewrite.
- The map never enters a content address, a BuildID or a compile key. Compiles are per interface;
  the map is per pin.

**The proposed Malloy API.** The map needs one change in Malloy (M0): a `relationBindings` option
at SQL generation, consulted before the build manifest and the `virtualMap`; a dialect hook that
renders a snapshot read; and source lineage (`extends` and the chain of ancestors) on every source,
so a `source:` key reaches extensions. A `refused` entry raises a Malloy error that Publisher maps
to 409 `SOURCE_REFUSED`. The build manifest stays (K-F); an entry pre-empts a manifest hit only
where Publisher binds that source.

**What the map cannot carry.** A table with a *different interface* from the source it replaces:

- a `#(materialize)` table, which stores computed dimensions and inlined joins as columns (M-6);
- a move onto another connection or dialect (an extract re-rooted from its warehouse onto
  DuckLake).

Those stay as declaration rewrites. Their table handle still arrives through the map.

## The sequence

| PR | What it does | README rows it deletes | Depends on |
| --- | --- | --- | --- |
| **PR A** | The binding store: one `Resolution` per handle at the pin. Built tables (`stored:`), extract generations and refusals become handles. The extract state machine (`targetStates`, `generationOf`, `lastServed`) and compiler-key filing (K-3) move into it. | none alone; prepares 1, 3 | K-1 (#2518) |
| **A2** | Build-run resolution joins the store. | none; prepares P4 | #2506, PR A |
| **K-E** | Stored tables get generation = build. | 4 | #2506, A2 |
| **M0** | Upstream Malloy: `relationBindings`, snapshot reads, source lineage. **On hold.** The fallback is a pinned patch of Malloy, used only if P1 is ready before upstream ships, and dropped at the first release that ships it. | none | none |
| **P1** | Persisted objects and served-copy bindings: the pin emits the relation map. Persisted views, queries and rollup tables, and the served copy's table, arrive through it. `source:` keys replace compiler-key filing. The three-way manifest / held `virtualMap` / decline branch goes. | 1 (stored half) | PR A; M0 or the patch |
| **P2** | Extracts with snapshots: `table:` entries at a DuckLake snapshot replace `ExtractBoundConnection`'s rewriting. The view-call target, the extract's spans and its chain walk move onto the shared ones. `.sql()` per M-4. | 1 (extract half), 2 (part), 3 | P1; M0's snapshot reads |
| **P3** | `#@ persist` query sources served from a `source:` entry, with no served copy. Held reads become entries. | none; shrinks row 2's remainder | P1 |
| **P4** | Build runs read a run-scoped map. A strict upstream is a `refused` entry with a code. | none | P1, A2 |
| **Plan** (name pending: Kyle) | Plan extracts in two steps (row 5). Not part of the binding work. | 5 | none |
| **Address** (name pending: Kyle) | One address scheme (row 6). Breaking minor only. | 6 | **decision pending: Kyle** |
| Later | M-4's refusal (one release after P2) deletes `extracts/extract_rename.ts`. M-5: warehouse snapshots. M-6: revisit the served copy after P1–P4. | 2 (rest, if M-6 allows) | P2; M-6 |

## The six rows

Line counts are measured (`wc -l`, or the line range named). "After" is the single implementation.

| # | README row | Duplicated today | The single implementation after | PR that deletes the second | Dependency |
| --- | --- | --- | --- | --- | --- |
| 1 | **Binding delivery** | Stored: the served copy re-roots the author's declaration text onto the stored table (`materialization/serve/served_copy*.ts`, 10 files, 8,424 lines), its table reaches the compile through a `virtualMap` (`serve/bindings.ts`, 80) and compiler-key filing (`domain/binding.ts` l.395–560, about 165). Extract: `ExtractBoundConnection` rewrites every SQL statement as it runs (`extracts/extract_binding.ts` l.1389–3055, 1,667 lines; `admit` l.2307–2451, `moved` l.1988–2013, `recheck` l.2671–2684; `extracts/extract_rename.ts`, 157). | One relation map, built from the binding store at the pin, handed to Malloy at SQL generation. No SQL is rewritten after Malloy emits it. | **P1** (the stored half: `virtualMap` delivery, compiler-key filing and the three-way branch go) and **P2** (the extract half: `admit`, `moved`, `recheck`, `lastServed` and the per-statement rename go). | M0 (on hold) or the pinned patch. M-6: the served copy's text survives for `#(materialize)`; only its table handle moves to the map. M-4: `.sql()` keeps the rename for one release after P2. |
| 2 | **Declaration spans and chain walks** | Lexer tokens: `materialization/text/declaration_text.ts` (820; `declarationSpans` l.42–148, `declaredBaseName` l.383–465) and the served copy's ancestor walk, `text/kept_ancestors.ts` (774). Parse tree: `extracts/extract_scan.ts` (3,820), `derivesFrom` l.2405–2427, `rerootOf` l.2457–2503, `rerootedText` l.2505–2540, and the chain entries inside `declarationsOf` l.2559–3624. | Spans: one lexer reader, `text/declaration_text.ts`, for both re-roots. Chain walks: the compiled source lineage Malloy carries (M0), for the extract side. | **P2**, in part: the extract re-root's spans move onto `declarationSpans`, and its chain walk onto the compiled lineage. **Not fully collapsed by P2:** the served copy's text walk (`kept_ancestors.ts`) survives, because the `#(materialize)` served copy still rewrites text. | M-6. The row reads "one span reader, two chain walks" after P2, and collapses only if M-6 retires the served copy. |
| 3 | **The exact-view-call predicate's two targets** | One predicate, `view_call.ts` (134), with two targets. The view leg matches by the called source's sourceID and the persisted view's plan (`materialization/serve/view_variants.ts` l.244–257). An extract's view target matches by IR `location` (`extracts/extract_reroot_query.ts` l.91–112, with `isAt` in `view_call.ts` l.48–60). | One target: the binding store's view handle, matched by the called source's sourceID and the view name. Each mechanism keeps its own outcome (decline vs re-root or 400). | **P2**: the IR-location target and `isAt` go. | PR A (extract view targets are handles in the store). |
| 4 | **Build protocol and generations** | Stored, no generation: staging and swap (`run/database_build_strategy.ts`, 630), the ownership mark (`run/table_ownership.ts`, 620), the committer (`run/manifest_committer.ts`, 789), the ledger (`domain/table_ledger.ts`, 185). Extract, write-once generations: the claim, write-once check and tagged commit (`run/extract_catalog.ts`, 768), the builds (`run/extract_build.ts`, 725), the generation rules (`domain/extract_generation.ts`, 561), the instruction's required generation (`domain/extract_instructions.ts`, 311). | One generation concept: every build commits a generation (a stored table's is its build), recorded once, with one meaning for the instruction's `generation`, `appliedGeneration` and the manifest entry's `generation`. The physical write stays per mechanism (swap onto a stable name vs write-once `<address>__g<N>`); a stored table takes no `__g<N>` name and no destination. | **K-E** | #2506 (one run walk, a top-level generation); A2. |
| 5 | **The plan** | `PlanLifecycle` (`materialization/plan_lifecycle.ts`, 979) holds the `PackagePlan` and the planned extracts side by side (`materialization/extract_plan_state.ts`, 85), joined by `plan/extract_plan.ts` (133). Extracts are planned after the worker, with origin I/O (`ExtractBinder.planExtracts`, `extract_binding.ts` l.5570–5730). `getExtractPlan` still serves (`package_materialization.ts` l.312, `package.ts` l.3208, `host.ts` l.112, three call sites in `run/materialization_service.ts`). | Plan extracts in two steps. Step one, the declared plan, in the load worker inside the `PackagePlan`: address, target, kind, reads, freshness and incremental rule, from the declaration and connection config, with no origin I/O. Step two, the origin facts after (describe, dialect, encoding, origin findings), under the bound the extract plan state applies today. `getExtractPlan` goes; callers read `getBuildPlan()`. | **Plan** (name pending: Kyle), its own PR. Not covered by the binding work. | None. To confirm in that PR: every connection identity the address folds resolves in the worker. |
| 6 | **Connection identity and address inputs** | Stored: `plan/addressing.ts` (944), `computeSourceEntityId` l.313–360 folds the connection digest (fingerprint-aware) with the compiled SQL, the table fold and upstream schemas. Extract: `extracts/extract_name.ts` (114) hashes the Malloy text, `into=`, environment, package and each read connection's identity from `extracts/extract_connection_identity.ts` (579). | **Recommended:** the extract scheme for both: Malloy text plus connection identity. A Malloy upgrade alone then re-addresses nothing. | **Address** (name pending: Kyle), in a breaking minor only. | **Decision pending: Kyle.** Unifying re-addresses every table of one kind, so all of them rebuild once. Under the recommendation that is every stored table. The trade: a Malloy change to emitted SQL no longer re-addresses a stored table, so equals-live rests on R4 and a deliberate scheme bump. |

## Stays per mechanism, by design

These are mechanism, not duplication. No PR here removes them.

- **Freshness consequence.** Past its bound, a stored table falls back per `freshness.fallback`; an
  extract's readers are refused.
- **Outcome fallback.** A stored table this deployment cannot build is answered live; an extract
  answers 409.
- **Correctness invariant.** Stored equals live (R4); an extract equals its origin at `dataAsOf`.
- **Rollups.** A rollup falls back to its base unless `refuse` (K-B).
- **The physical write.** Swap onto a stable name vs a write-once generation, and the retention and
  reclaim that follow from it.
- **Where a table lives.** The `database` tier vs the `extract` tier.
- **The view-call outcome.** The view leg declines a refinement; an extract re-roots it or refuses
  it with 400.
- **The extract's connection move.** Re-rooting a declaration from its warehouse onto DuckLake is
  a different connection and dialect, so it stays a text rewrite.
- **The extract stand-in.** Readers of an extract compile against its predicted interface.
- **`timezone:`.** An extract refuses a query's `timezone:`, since its values were computed at build.

## Done when

- Each PR's description names the README row it deletes.
- The same PR rewrites that row of "Shared concepts, one implementation each" to a single "one
  place", and removes the matching sentence from "Re-root" in the glossary where it applies.
- A row that only partly collapses (row 2 after P2) says what remains and which step finishes it.
- The initiative is done when no row of that table names two implementations, except a remainder
  this page names with its dependency (M-6).

## What `extract_binding.ts` keeps and what goes

The file is 6,117 lines today. Estimates are order of magnitude.

| Part | Lines today | Fate | PR |
| --- | --- | --- | --- |
| The declaration scan, its describes and load outcomes (`ExtractBinder.scan`, `deriveGenerated`, `describeHandWritten`, `describeAtOrigin` and kin, l.4114–5022) | about 900 | **Keeps** | — |
| Package-file hashing for the address (l.1013–1132) | about 120 | **Keeps** | — |
| Manifest-entry parsing (`ExtractManifestEntry`, l.1174–1217) | about 45 | **Keeps** | — |
| Incremental rules (`plannedIncremental`, `incrementalRefusal`, l.448–641) | about 195 | **Keeps** | — |
| The stand-in schema for compiles (`readTableSchemas`, `targetSchema`, `predict`, l.1821–2210) | about 315 | **Keeps**, as the interface readers compile against | — |
| The session and scope check (`destinationConnection`, `checkTables`) | about 60 | **Keeps** | — |
| The declaration re-root onto DuckLake (`rerootedText`, `rerootedFiles`) | about 140 | **Keeps** (a connection move) | — |
| The state machine (`targetStates` l.2452–2632, `generationOf` l.1218–1332, state branches of `statuses`, `lastServed`) | about 400 | **Moves** into the binding store | PR A |
| The per-statement rewrite (`admit`, `moved`, `recheck`, `asWritten`, `namedAsWritten`, `runSQL`'s admission) | about 300 | **Goes** | P2 |
| Generation confirmation per statement (`generationFacts`, `snapshotsChangingTables`, `snapshotTags`, `extractFacts`, l.2787–2949) | about 160 | **Goes**: the snapshot is resolved once at the pin | P2 |
| `.sql()` rename (`moveSql`, l.2272–2306) | about 35 | **Goes** one release after P2 (M-4) | Later |
| `planExtracts` (l.5570–5730) | about 160 | **Splits**: the declared half moves to the worker | Plan |

Outside the file, P2 also deletes the chained-extract build rename (`run/extract_build.ts`,
`buildChained`, about 70 lines) and the IR-location view target. The later M-4 step deletes
`extracts/extract_rename.ts` (157).

**Net for the file:** about −900 lines (−400 moved by PR A, −460 by P2, −35 later), plus the
`planExtracts` split. What remains is the scan, the interface and the connection move.

## Risks

| Risk | Guard |
| --- | --- |
| The map leaks into an address, a BuildID or a compile key, so tables rebuild or compiles miss. | A spec beside `inputs/check_moves_no_address.spec.ts` for every built kind. |
| A leg treats "bound" as "may answer", bypassing admission. | `admitRead` call sites stay; a spec asserts every leg answer passes admission. |
| A generation resolved anywhere but the pin. | The extract path reads only the store's resolution. |
| A snapshot entry on a dialect with no time travel. | Refused at plan or bind, never discovered at query time (M-5 keeps it DuckLake-only). |
| The pinned Malloy patch drifts on every Malloy bump. | Used only if P1 is ready before upstream ships; dropped at the first release that ships M0. |
| SQL goldens move as each kind switches. | Re-baselined once, in the PR that switches that kind. |
