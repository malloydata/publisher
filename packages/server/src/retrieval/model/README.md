# retrieval/model

## Purpose

Reads one loaded package into the shapes retrieval works on. Two views of the same package:

- the **entity index** (`PackageIndex`, [`package_entities.ts`](package_entities.ts)): every source, view, query, dimension, measure and join, with its doc, per-source context (joins, givens, filters, `#(authorize)`), the join topology and the sources a deny-all gate drops. A `get_context` listing is answered from it.
- the **catalog** (`Catalog`, [`catalog.ts`](catalog.ts)): the same surface as nodes and edges, with a source identified by its name and the file that defines it. The search index is built over it.

It also owns the request and result types of `get_context` ([`types.ts`](types.ts)) and the join reach of a source ([`reach.ts`](reach.ts)).

It does not build or store the search index ([`../index/`](../index/README.md)) and does not rank ([`../search/`](../search/README.md)). It does not compile Malloy or evaluate gates: it reads the compiled `Package` (`service/package`) and gate facts from `service/governance`. Parsing a `get_context` request into a `ResolvedRequest` is `mcp/tools/get_context_request.ts`. What the request and response look like to an agent is in [docs/ai-agents.md, "Discovery and grounding"](../../../../../docs/ai-agents.md#discovery-and-grounding).

## Interface

- [`package_entities.ts`](package_entities.ts): `getPackageIndex` and `packageIndexOf` (build or reuse a package's entity index), the doc readers `docOnlyText`, `docText` and `entityDocs`, `oneLineSummary`, `sourceContextKey`, `fieldPathOf` and record-member helpers. Called by [`../service.ts`](../service.ts), [`../index/`](../index/README.md), [`../search/`](../search/README.md), `mcp/tools/get_context_tool.ts`, `mcp/tools/get_context_levels.ts` and `test_helpers/`.
- [`catalog.ts`](catalog.ts): `catalogInputOf` and `buildCatalog`, called by `../index/index_build.ts`. The `Catalog`, `CatalogNode` and `CatalogSource` types are read across `../index/`, `../search/` and `test_helpers/fcj_fixture.ts`.
- [`reach.ts`](reach.ts): `reachOf`, called by `../search/group.ts`.
- [`types.ts`](types.ts): `SEARCH_TARGET_TYPES`, `ResolvedRequest`, `Entity`, `ResultEntity`, `SourceContextEntry`, `PackageIndex`, `SearchResult` with `searchAnswer` and `searchFailure`, `MAX_LIMIT`. Imported by every part of retrieval, by `mcp/tools/get_context_request.ts`, `get_context_tool.ts` and `get_context_levels.ts`, and by `test_helpers/`.

## Domain model

- **`Entity`** ([`types.ts`](types.ts)): one thing a package serves. `kind` is `source`, `view`, `query`, `dimension`, `measure` or `join`. It carries `name`, `source`, `modelPath`, a response `doc`, and `embedDoc`, which is doc text only and never carries an access predicate, because it can leave the machine. Also `relationship` (whether aggregating through it fans out) and, on a join, its target.
- **`PackageIndex`** ([`types.ts`](types.ts)): `pkg`, entities by id, `retrievalEntities`, `directEntities` (without joined copies), `topology` (sources each source reaches by joins), `sourceContext`, `droppedSources` (deny-all), and on a request's copy, `lockedSources` (hidden by the caller's `#(authorize)` lock).
- **`SourceContextEntry`**: a source's doc, joins, one-line summary, givens, `accessFilter`, `authorize` and filters, as `source_info` reports them.
- **`ResolvedRequest`**: a parsed `get_context` call: scope (environment, package, model path, source, entity), `searches` and `valueSearches` per target, `givens`, `filterParams`, `userPrompt`, `limit` and `offset`.
- **`SearchResult`**: an answer payload, or a failure with `SearchErrorDetails` and a `RetrievalReason`.
- **`Catalog`** ([`catalog.ts`](catalog.ts)): `nodes` (`CatalogNode`, keyed `kind:sourceKey:name`), `sources` (`CatalogSource`: model paths, defining file, `extendsKey`, `gated`, `partitionKey`, `readGivens`, fields), `edges` (`contains`, `joins`, `extends`, `depends`, `uses`), `joins` (every join path from each source, up to `JOIN_WALK_MAX_HOPS`) and a build `report`.
- **`ReachEntry`** ([`reach.ts`](reach.ts)): a source reached from another by joins, with hop count, every path, and the widest fan-out on the shortest path. Extensions are deliberately not in reach.

Lifecycle: both views are immutable once built. The entity index is cached per `Package` instance in a `WeakMap` held by the `RetrievalRegistry`; a reload builds a new `Package`, so its old index drops out. The catalog is rebuilt with each search index build.

## Architecture

[`package_entities.ts`](package_entities.ts) collects entities once per package from the compiled source infos and queries, applying hidden fields, deny-all gates and collapsed aliases in one place. [`catalog.ts`](catalog.ts) starts from that list and adds what only the compiled model knows: which file defines a source, which source it extends, and which fields an expression reads. [`reach.ts`](reach.ts) is pure and filters the paths the catalog already recorded; it never walks.

No I/O, no concurrency beyond the cache. Dependencies in: `@malloydata/malloy`, `@malloydata/malloy-interfaces`, `@malloydata/malloy-tag`, `service/package`, `service/governance`, `service/core` (annotations, identity), `service/model/ir`, `service/extracts/extract_scan`, and two small helpers from siblings (`../index/embedding_index.ts` for row keys, `../search/response.ts` for `entityId`). Dependencies out: the rest of retrieval, `mcp/tools/` and `test_helpers/`.

Tests: the specs here pin catalog building (`catalog*.spec.ts`), classification, `#(dbmeta)` docs, inherited and extended docs, hidden join targets, record members, topology and unserved copies.

## Where to start reading

1. [`types.ts`](types.ts): `Entity`, `PackageIndex` and the request shape.
2. [`package_entities.ts`](package_entities.ts): how a package becomes entities (`packageIndexOf`, `collectEntities`).
3. [`catalog.ts`](catalog.ts): nodes, edges and source identity.
4. [`reach.ts`](reach.ts): which sources a query from one source can use.
