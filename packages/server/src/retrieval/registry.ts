// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Everything retrieval remembers between calls, in one owner.
 *
 * Retrieval's state (index build states, the entity index cache, held result
 * pages, the embedding sync queue, memo caches, the chat model, the
 * value lookups' wording and slot pool) lives on one RetrievalRegistry. The
 * composition root (buildApp) builds one and hands it to the
 * RetrievalService, which passes it, or the one field a callee needs, to
 * retrieval's modules as an argument. No module reads a registry it was not
 * given: a spec that wants a clean slate builds a fresh one.
 *
 * Caches keyed by a Package (or by something a Package owns) stay WeakMaps:
 * a reload builds a new Package, so a stale entry drops out on its own.
 */

import { QuerySlots } from "../service/query/query_concurrency";
import type { Package } from "../service/package/package";
import { SerialQueue } from "./index/embedding_sync_queue";
import type { FcjState, LoadedIndex, ServedPackage } from "./index/fcj_state";
import { SchemaIndexCaches } from "./index/schema_index";
import type { SummaryHashesCache } from "./index/source_summaries";
import type { IndexValueFetcher } from "./index/values_index";
import { ChatModelSlot } from "./llm/chat_model_slot";
import type { PackageIndexCache } from "./model/package_entities";
import { HeldResults } from "./search/held_results";
import type { QuerySetupWording, ValueQueryDeps } from "./search/values";

interface RetrievalRegistryOptions {
   /**
    * The process's query-slot pool, which value lookups take a slot from.
    * Defaults to a pool of the registry's own (a spec's).
    */
   querySlots?: QuerySlots;
   /**
    * How a value lookup words a refusal. The composition root passes the MCP
    * tools' words; undefined leaves the query path's (search/values.ts).
    */
   setupWording?: QuerySetupWording;
}

export class RetrievalRegistry implements ValueQueryDeps {
   /** Each package's search index build: building, ready or failed (engine_state.ts). */
   readonly engineStates = new WeakMap<Package, FcjState>();
   /** The index a load made from stored rows, until its package serves (engine_state.ts). */
   readonly loadedIndexes = new WeakMap<Package, LoadedIndex>();
   /** The packages that served, by environment and name, whose indexes checkIndexes looks at. */
   readonly servedPackages = new Map<string, ServedPackage>();
   /** The packages searched since their index was last built. */
   readonly searched = new WeakSet<Package>();
   /** The packages whose binds rebuild their index's values (package_embedding.ts). */
   readonly bindWatched = new WeakSet<Package>();
   /** Test seam: stands in for the warehouse when the value index reads data. */
   valueFetcherOverride: IndexValueFetcher | undefined;
   /** The process-wide chat model and the LLM settings in force. */
   readonly chat = new ChatModelSlot();
   /** Each package's entity index, built once per Package (package_entities.ts). */
   readonly packageIndexes: PackageIndexCache = new WeakMap();
   /** Result pages a paged get_context answer holds for its later offsets. */
   readonly heldResults = new HeldResults();
   /** The one queue every embedding sync goes through: the provider's rate limit is the process's. */
   readonly embeddingSyncQueue = new SerialQueue();
   /** Current source-summary input hashes per frozen entity list (source_summaries.ts). */
   readonly summaryHashes: SummaryHashesCache = new WeakMap();
   /** search_database_schema's in-memory vector and lexical indexes (schema_index.ts). */
   readonly schemaIndex = new SchemaIndexCaches();
   /** Test seam: a get_context deadline shorter than the default. */
   searchDeadlineMs: number | undefined;
   readonly querySlots: QuerySlots;
   readonly setupWording: QuerySetupWording | undefined;

   constructor(options: RetrievalRegistryOptions = {}) {
      this.querySlots = options.querySlots ?? new QuerySlots();
      this.setupWording = options.setupWording;
   }
}
