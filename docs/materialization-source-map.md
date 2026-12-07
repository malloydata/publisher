# The source map (materialization v2, phase 3)

The source map is one read-only description of a model's sources, built from
the compiled `ModelDef` through the governance IR's source graph
(`governance/ir/source_graph.ts`). Every materialization reader that today
walks the IR on its own reads the map instead: the build planner, the serve
shape, the path report, the serve verdicts, and in phase 3 the build-file
generator, the re-root rewriter and the router's catalog.

It answers three questions about any source:

1. **What is it built from?** Its chain of segments down to a table or SQL
   source, through `extend`, renames, query-shaped segments and composites.
2. **What does it add on each segment?** Fields, joins, filters, views, and
   the annotations that apply there.
3. **Which stored table can stand for which segment?** The tables the build
   plan addresses, linked to the segments they materialize.

It records structure. It computes no content address (that is the build
plan's, phase 3 PR 2), writes no Malloy text (the rewriter's and generator's,
PR 3 and PR 2), and edits nothing in the IR.

## What this pull request builds, and what later ones add

This note describes the map phase 3 needs. Phase 3's first pull request builds
the part today's readers use; the rest lands with the pull request that first
reads it.

| Part | Status |
| --- | --- |
| Nodes by `sourceID`, a name index per model, kind, base edge (`extends`, rename, query base), a composite's members | Built (PR 1) |
| The chain walk (path report), reachability (unreachable verdict), the build-side reach (chained builds) | Built (PR 1), replacing three hand-written walkers |
| The keying rule for stored-table eligibility, the bind filter and the verdicts' bind check | Built (PR 1); the ratchet spec lists the name-keyed uses left to migrate |
| Pipeline references on each node | Read on demand by the walks (`pipelineReferences`); stored on the node with PR 2's generator |
| Joins (relationship, target, added or inherited, cross-connection mark) | PR 3 (rewriter) and PR 4 (joins) |
| Annotations per segment, origin connection | PR 2 (generator) |
| Links to stored tables by `(sourceEntityId, destination)`, and a package-wide union by `sourceID` | PR 3, with the router's catalog |
| Hop readers moved into `governance/ir/source_graph.ts` | The base edge (`sourceBaseEdge`, `nextSourceInChain`, with the inferred edge of a table-backed extension) moved with extension tables; the pipeline reader lives in `source_map.ts` until governance needs it. The map still walks pipelines itself (`pipelineReferences`, `reachableSourceIDs`) and holds no text ranges; moving those walks into `source_graph.ts`, and one reader of author text, are phase 5's simplification pass (decided 2026-11-12) |

## The keying rule

Five identities, each used for one thing:

| Identity | Key | Used for |
| --- | --- | --- |
| A declaration | `sourceID` (`name@<model URL>`) | Every map, gate and lookup about a source |
| A stored table | its address: the content address (`sourceEntityId`, computed once per plan in `plan/addressing.ts` and held in `PackagePlan.addresses`), its tier, and its place, the source's own connection (a binding's `connectionName`). Where Malloy files the table under another key, the plan records that key in `PackagePlan.compilerKeys` | Bindings, the catalog, verdicts and the path report |
| An extract | the second address kind: its address, `<target>__x<16 hex>`, which is also its `sourceEntityId`: a hash of the extract query's text and every definition it reads, `into=`, the environment and package, and each read connection's dataset identity, never the emitted SQL ([docs/extracts.md](extracts.md#the-tables-name)); each build is a generation, `<address>__g<N>` | Its plan entry, manifest entry, binding and `/status` row |
| A physical table | a name in a place (a connection, or for an extract the storage destination over its managed catalog), compared by the keys in `domain/physical_table.ts`, each named for what it is safe for; a run records one as a `TableRecord` | Builds, claims, uniqueness, the reclaim. Never a binding or a gate |
| A name | the name in one model's namespace | Display and logs only |

There are two address kinds, one per mechanism, and they guarantee different
things:

| Address kind | Inputs | Moves when | Scope |
| --- | --- | --- | --- |
| Stored address (`sourceEntityId` of a stored table) | the connection's digest, the compiled SQL, the table fold and the upstream schemas the build reads | the emitted SQL, an upstream's native types, or the connection changes | the same in every package that compiles the same SQL on the same connection; the package is in the table's name, not its address |
| Extract address (`<target>__x<16 hex>`) | the extract query's Malloy text and every definition it reads, `into=`, the environment and package, and each read connection's identity | the query text, a definition it reads, the destination, or a read connection's dataset changes; never a Malloy upgrade alone | one package in one environment |

The two kinds read a connection differently: the stored address folds the
connection's digest, the extract address its identity
(`service/extracts/extract_connection_identity.ts`), which refuses a
connection that cannot say which dataset it reads. They are not one function,
since either choice would move every address of the other kind. The stored address keeps folding the emitted SQL; whether it should
follow the extract address and fold a semantic hash instead waits on a
semantic hash from Malloy core.

An extract's address is also the prefix of its physical names: each build is a
write-once generation, `<address>__g<N>`, and a binding names the generation
it reads. A stored table's physical name is never part of its address.

The address is not yet one named type: its parts travel together on the
table plan, the manifest entry and the binding. The rules that judge a table
by its address key by the content address alone: `ungatedTableAddresses` and
`keptTableAddresses` (`serve/bind.ts`) are sets of `sourceEntityId`s, so every
source sharing an address is judged together.

A name is never a map key or a gate. Names are neither package-unique (two
models may declare `orders`) nor stable across import (a re-export can rename),
and keying by name is the most frequent bug class in phases 0–2 (#6644, #7078,
and findings in the #1606, #1610 and #1611 reviews). A test fails if a
materialization map is keyed by a source's `.name`.

`sourceID` survives import and re-export: a source declared in `model.malloy`
and re-exported by `index.malloy` keeps `orders@…/model.malloy` in both. So the
map gives a re-exported source the same node, the same chain and the same
tables in every model that can see it. That is what lets a rollup over a
re-exported source route identically through `index.malloy` and its declaring
file (the review's bug 1 and bug 8 are this class).

## What a node records

One node per declaration, keyed by `sourceID`:

- **Identity:** `sourceID`; the declaring model (the URL in the `sourceID`);
  and, per model that can see it, the name it has there. Names are an index
  onto nodes (`name → sourceID` per model namespace), never the other way.
- **Kind:** table, SQL, `extend`, rename, query-shaped (`x is y -> { … }`) or
  composite (`compose(a, b)`, with its members in order; a composite has no
  single base).
- **Base edge:** the one source it is built from, with the hop that reaches
  it: `referenceID` (a rename, read first: Malloy copies the referent's own
  `extends` onto a rename, so a rename's `extends` names the grandparent),
  `extends` (an `extend`), or `query.structRef` (a query-shaped segment,
  including a query over a composite, whose base is the composite). Malloy
  records `extends` only on an extension of a query or SQL source; for an
  extension of a table-backed source the base is read from the compiled
  structure, never from text: the annotations object it shares with its base
  (or its own object's `inherits`), the same table, its base's fields copied
  unchanged or renamed, its base's filters opening its own, and a declaration
  order the model shows. Two candidates neither of which holds the other, or
  one of unknown order, give no edge. A table, SQL source or composite has none; the member Malloy
  resolves for a query over a composite (`query.compositeResolvedSourceDef`)
  is read by reachability, not recorded as a base. When a hop does not
  resolve in the model, the chain falls through to the next hop, as the walks
  before the map did. A base the registry
  cannot resolve is recorded by its id as unresolved, never dropped.
- **Pipeline references:** the other sources a query-shaped segment's pipeline
  reads, and whether the pipeline was too deep to read (which counts as
  reaching an unidentified source, never as reaching nothing).
- **Joins:** name, relationship (one, many, cross), target (a `sourceID`, or an
  embedded definition as a child node), whether this node added it or
  inherited it from its base, and whether the target is on a different origin
  connection.
- **Annotations:** which annotations apply on this segment, read through the
  annotation reader (`annotation_reader.ts`): `#@ persist`,
  `#@ preaggregate`, `#(authorize)`, `#(access_filter)`, `#(carries)`,
  `#(classification)`. Each records whether the node wrote it or inherited it.
  `#@ persist` is inherited along `extend` and renames, never across a
  query-shaped segment, so a persisted source's extension shares its table.
- **Origin connection.**

A **segment** is the run of nodes between two query-shaped boundaries:
an extend chain over one base. Query-shaped segments are where the rewriter
can re-root, and where a stored table stands for everything below it.

## Stored tables

The map links nodes to the build plan's tables, keyed by
`(sourceEntityId, destination)`:

- a persisted node's own table, from the plan entry for its `sourceID`;
- a rollup's table, recorded under the rollup's own synthesized `sourceID` and
  its base node's `sourceID`, not under a generated name;
- for each node, the tables up its chain that can stand for one of its
  segments: the candidates the router and rewriter consider.

Several nodes share one table when they share an address (a base and its
extension, or two sources with identical SQL). The map keeps that many-to-one
link; it does not decide which node "declared" the table, since `#@ persist` is
inherited and nothing on a definition says so.

## How it reads the IR

Read-only, through `source_graph.ts`'s hop readers
(`resolveDeclaredSource`, `resolveExtendedSource`, `resolveQuerySourceBase`,
`resolveCompositeResolvedBase`). The map adds the readers it needs that don't
exist yet (renames, pipeline references, joins) to `source_graph.ts` as pure
functions over compiler-set IR, so governance and materialization keep one
reader of the chain. No IR edits, no compiler internals beyond what governance
already reads (see the note on Malloy text over compiler internals).

**The rule: the source map never walks segments itself.** Structural reading of a
source's segments (its extends chain, renames, query bases, composites, joins and
what a struct reaches) belongs in `governance/ir/source_graph.ts`, which every part
of Publisher that needs segments reads. The source map is materialization's view
over that structure: it adds only what materialization needs (keying by `sourceID`,
stored tables, addresses, which annotations apply where). A walk the map needs and
`source_graph.ts` lacks is added there first, as a pure function, and the map calls it.

Built once per model per load (and per rebind where a binding generation
matters), memoized, and unioned per package by `sourceID`, so a source several
models import is one node.

## Cross-file chains, imports and re-exports

- **Imports:** an imported source's node is its declaring model's, found
  through `ModelDef.sourceRegistry` or the inline definition on
  `query.structRef`. Its chain continues into the declaring file.
- **Re-exports through `index.malloy`:** the re-exported name maps to the
  declaring `sourceID`. Curation decides visibility (what the package
  publishes); it never changes identity.
- **Aliases** (`source: misc is orders extend {}`) are their own nodes with
  their own `sourceID`, whose base edge is the aliased source.

## Query-shaped segments

`source: daily is orders -> { group_by: …; aggregate: … }` is a node with base
`orders` and a pipeline. A persisted query-shaped source is the unit the
build-file generator emits and the rewriter re-roots at. Its pipeline
references are recorded so the build side knows which other sources (and
which of their tables) a build reads.

## Cross-connection joins

A join whose target is on a different origin connection is marked. Malloy
refuses such a join in the author's file (`join-connection-mismatch`), so a
model that has one fails to load and never reaches the map. A re-root keeps
the source on its own connection (a stored table) or reads its extract's
generation in the extract's catalog, so no re-root creates such a join.

## Who consumes it

- **Build side (PR 2):** the generator walks a persisted node's segments to
  emit its query-shaped build source. A chained build's "which persisted
  sources and which raw leaves does this reach" is a walk over the map that
  stops at persisted nodes (replacing `reachedPersistedSources`).
- **Serving core (PR 3):** the rewriter takes a query's source node, walks its
  chain to the nearest table that can stand for each segment, and re-roots the
  text onto it. One predicate (`service/view_call.ts`) decides whether a query calls a
  stored view exactly, for two targets: a stored table (`virtual()` on the
  source's own connection) and an extract's generation (its table in the
  extract's catalog, with the projection marker). The declaration spans and
  chain walks are still two: the served copy's over lexer tokens, the extract
  re-root's over the parse tree.
  The outcomes stay each mechanism's: a stored source whose view is not
  called exactly answers live; an extract view called any other way is
  refused (400), since an extract never answers live.
- **Router and catalog:** the per-table catalog the phases 0–2 review
  recommends is the map's table links joined with the plan and the bindings,
  computed at bind time. Verdicts, the path report's `considered` and
  `notConsidered` (siblings and below), reachability for the unreachable
  warning, and the router all read it.

## What this pull request changes

No routing or serving behaviour changes. R4, hammer, the path report and
verdict tests stay green.

- The map module, on `source_graph.ts`.
- The three hand-written chain walkers are replaced by map walks:
  - `reachedPersistedSources` (`materialization_serve_transform.ts`, since
    deleted; the walk is now `reachPersisted` in `text/source_map.ts`), the
    build-side reach that stops at persisted sources;
  - `sourceChainOf` (`query_path.ts`), the chain the path report and router
    candidates read;
  - `sourceIDsReachedFrom` (`serve_verdict.ts`), reachability for the
    unreachable verdict and warning. Today this scans every nested object for
    any `sourceID`, `referenceID` or `extends` string, conservatively. The map
    walk follows declared edges; a differential test over the bundled
    packages, the test fixtures and the hammer models asserts it reaches at
    least everything the scan did, so no package gains a false `unreachable`.
- The keying rule where the map is consumed: stored-table eligibility and the bind
  filter move from source names to `sourceID`s, and rollups are recorded by
  their synthesized `sourceID` instead of passing on their generated names.

## Where phase 0's remaining checks are verified

| Check | Verified in |
| --- | --- |
| Rolling-window reads at the window's edges with a pinned clock | PR 5 (rolling windows), over the map's segment that carries the window filter |
| The text reader for a query that starts from a view | PR 3 (rewriter), which reads a view-start query through the map's view on the node |
| The served copy's answers equal the hand-written `->` form's on the #7098 fixture | PR 6 (v1 cutover), the public gate fixture |

## Open points

1. **One listing per rollup.** Resolved for `#(rollup)` (phase 4 PR 1):
   a rollup is planned only in the model that declares its base, keyed by its
   own `sourceID` (`<rollup>@<declaring model>.preaggregate.malloy`), so the
   build plan lists it once. `#@ preaggregate` keeps its per-model companions,
   and their duplicate listings, until its reader is removed.
2. **Pipeline references and inheritance.** `#@ persist` is not inherited
   across a query-shaped segment; a pipeline reference reads another source's
   table but never inherits its annotations. The map records the reference
   and nothing else.
