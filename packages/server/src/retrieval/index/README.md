# retrieval/index

## Purpose

Builds, stores and refreshes each package's search index: the thing a ranked `get_context` call searches. A load makes a package's index from stored rows before the package serves (a start makes them after its last compile, one at a time, before it is ready); only when a row is missing does a build run, in the background. Rows are cached by content, so an unchanged package costs no model or embedding call. It also holds the table ranking behind `search_database_schema` ([`schema_index.ts`](schema_index.ts)) and the purge a deleted package or environment owes.

It does not answer a request; that is [`../search/`](../search/). It does not read the compiled model into entities and a catalog; that is [`../model/`](../model/). It does not talk to vendors; that is [`../llm/`](../llm/README.md). The user-facing behaviour (when indexing starts, what leaves the machine, the readiness route) is in [docs/configuration.md, "Embeddings"](../../../../../docs/configuration.md#embeddings), ["Source summaries"](../../../../../docs/configuration.md#source-summaries) and ["Dimension value search"](../../../../../docs/configuration.md#dimension-value-search).

## Interface

- [`engine_state.ts`](engine_state.ts): `indexFromStored` (before a package serves), `startIndex` (once it serves), `checkIndexes` (once a minute), `refreshValuesAfterBind`, `fcjStateOf`, `fcjStatusOf`. Called by [`../service.ts`](../service.ts) and [`package_embedding.ts`](package_embedding.ts); [`../search/engine.ts`](../search/engine.ts) only reads the state.
- [`stored_only.ts`](stored_only.ts): `StoredOnly` and `NotStoredError`, how a build is held to stored rows.
- [`package_embedding.ts`](package_embedding.ts): `startPackageEmbeddingSync` and `getPackageEmbeddingStatus`. Called by [`../service.ts`](../service.ts) (`onPackageLoaded`, `status`).
- [`index_build.ts`](index_build.ts): `buildFcjIndex` and the `FcjIndex` type, read by every box in `../search/`.
- [`purge.ts`](purge.ts): `deletePackageEmbeddings`, `deleteEnvironmentEmbeddings`. Called by [`../service.ts`](../service.ts) (`purge`).
- [`schema_index.ts`](schema_index.ts): `rankTables` and `SchemaIndexCaches`. Called by [`../service.ts`](../service.ts) (`rankSchemaTables`) and `mcp/tools/search_database_schema_tool.ts`.
- [`values_index.ts`](values_index.ts): `ValueIndex`, `buildValueIndex`, `indexValueFetcherFor`. The `ValueIndex` is read by `../search/` (`authorize.ts`, `find.ts`, `judge.ts`).
- [`source_summaries.ts`](source_summaries.ts): `resolveSourceSummaries`, `loadSourceSummaries` (called by `engine_state.ts`) and the `StoredSourceSummary` type (read by `../search/response.ts`).
- [`catalog_store.ts`](catalog_store.ts): `ENGINE_TABLES`, the tables the engine writes (`storage/duckdb/schema.ts` refers to it).
- [`embedding_index.ts`](embedding_index.ts): `EmbeddableEntity`, `entityRowKey`, `humanizeName` and the `EmbeddingIndexStatus` shape.
- [`embedding_sync_queue.ts`](embedding_sync_queue.ts): `SerialQueue`; [`fcj_state.ts`](fcj_state.ts): `FcjState`. Both are held by [`../registry.ts`](../registry.ts).

## Domain model

- **`FcjIndex`** ([`index_build.ts`](index_build.ts)): one package's built index. Fields: `catalog`, `derived` (search text per node), `parts` (doc parts per node), `questions`, `vectors` (unit embedding rows per node), `keyword` (a BM25 `KeywordIndex`), `values` (the `ValueIndex`), `valuesDueAt`, `summaries` (one-line summary per source), `provider` (null with no embedding provider), and the build `report`.
- **`FcjState`** ([`fcj_state.ts`](fcj_state.ts)): the build state of one `Package` instance. `building` (with progress) → `ready` (holding the `FcjIndex`) or `error` (with `failedAt`). A `ready` state can carry a pending rebuild: `rebuildAt` after failed value reads or a failed rebuild, `valuesDueAt` for live-source values coming due, and `lacked` when a credential file held no key at build time. A failure also keeps a digest of the credentials it ran under (`failedWith`). The check that finds the rebuild due starts it behind the serving index; a request starts nothing.
- **`EmbeddingIndexStatus`** ([`embedding_index.ts`](embedding_index.ts)): what the status route reports: `lexical`, `indexing`, `ready` or `error`, with row counts and the engine's own state under `fcj`.
- **`DocParts`** ([`doc_parts.ts`](doc_parts.ts)): a doc split into `what` (searched), `values`, `rules` and `examples` (shown only to the judge, never embedded).
- **`IndexedValue`** ([`values_index.ts`](values_index.ts)): a value of an `#(index)` dimension, or one a doc lists (`origin` is `data` or `doc`), held in memory, with the partition key it was read under for a gated source.
- **`ValueRefresh`** ([`value_refresh.ts`](value_refresh.ts)): when a live-source dimension's values are re-read (its own window, the package window or schedule, else every 24 hours). See [docs/freshness.md](../../../../../docs/freshness.md).

## Architecture

The build pipeline ([`index_build.ts`](index_build.ts)):

```
catalog -> doc parts -> derived text -> value index -> questions ->
vectors -> value vectors -> keyword index
```

- [`doc_parts.ts`](doc_parts.ts) splits long docs, by the chat model when one is configured, else by rule.
- [`derived_text.ts`](derived_text.ts) writes each node's search text from its name, doc and surroundings.
- [`questions.ts`](questions.ts) asks the chat model for three questions per field and view; each is embedded as its own row.
- [`vectors.ts`](vectors.ts) syncs embedding rows by what they were made from and holds them in memory as unit vectors.
- [`values_index.ts`](values_index.ts) reads `#(index)` dimensions through the normal query path (`../search/values.ts`), so the gate of the source each value is read through applies.
- [`keyword.ts`](keyword.ts) builds an in-memory BM25 index, one list of documents per word; nothing is stored.

Beside that pipeline, [`engine_state.ts`](engine_state.ts) has [`source_summaries.ts`](source_summaries.ts) write a paragraph and a one-line label per source (when the package turns summaries on), and passes the stored ones into the build.

A step that needs the chat model and cannot get it is skipped and named in the build report. Only an embedding failure fails the build.

Concurrency: [`engine_state.ts`](engine_state.ts) runs every build on the registry's one `SerialQueue`, because the embedding provider's rate limit belongs to the process. The state is held per `Package` in a `WeakMap`; a reload is a new `Package` and gets a new build. A request never waits on a build: it answers `indexing`. A failed build is tried again by the check once `PROVIDER_FAILURE_COOLDOWN_MS` is over, or sooner when a credential file changed since that build started. A ready index whose vectors were made at another address than a call goes to now is read as being built (`fcjStateOf`).

Persistence: vectors, value reads and summaries go to the derived store (`storage/derived_store.ts`), a file beside `publisher.db`. A row belongs to a package and is found by a hash of everything it was made from (`service/address/derived_keys.ts`), so a row that is found is current. Each batch is saved as it arrives; a build deletes the rows it no longer wants, a `vector` only after 30 days. Doc parts and questions stay in the catalog database (`publisher.db`), cached by input, prompt and model hash (`../llm/llm_cache.ts`). `ENGINE_TABLES` lists the engine's tables there, four of which are only kept, empty, for a rollback to 0.32.x. The catalog itself lives only in memory. [`purge.ts`](purge.ts) deletes a package's or an environment's rows from both.

Dependencies in: [`../model/`](../model/), [`../llm/`](../llm/README.md), `../search/values.ts` and `../search/value_match.ts`, `service/package`, `service/materialization` (freshness), `storage/derived_store`, `storage/duckdb`. Dependencies out: [`../search/`](../search/), [`../service.ts`](../service.ts), [`../registry.ts`](../registry.ts), `mcp/tools/search_database_schema_tool.ts`, `test_helpers/`.

## Where to start reading

1. [`index_build.ts`](index_build.ts): the build pipeline and `FcjIndex`.
2. [`engine_state.ts`](engine_state.ts): when a build runs and what a request sees meanwhile.
3. [`values_index.ts`](values_index.ts): stored values and how gates govern them.
4. [`vectors.ts`](vectors.ts): embedding rows, facets and the hash-keyed sync.
