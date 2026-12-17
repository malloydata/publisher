// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the rest of the server shares about an entity's identity in the search
 * index. The index itself is the find, list, judge engine's (index_build.ts);
 * the clean-up of a deleted package's rows is purge.ts.
 */

/** The subset of the tool's Entity shape the index needs. */
export interface EmbeddableEntity {
   kind: string;
   name: string;
   source: string | undefined;
   modelPath: string;
   // Doc text only (see package_entities docOnlyText). Deliberately NOT
   // the response `doc`, which can fall back to raw annotation lines and
   // would leak #(authorize) predicates to the embedding provider.
   embedDoc: string;
   /** Malloy type of a dimension or measure; absent on other kinds. */
   dataType?: string;
   /** Authored expression text. */
   code?: string;
   /** Join cardinality, on `kind: "join"` entities only. */
   relationship?: string;
   /**
    * On a `join`: the source it joins to, when the compiled model names one.
    * Read by the source summary to nest a joined source's fields.
    */
   joinTarget?: string;
   /** The file that defines `joinTarget`: the name alone is not an identity. */
   joinTargetModelPath?: string;
   /** On a joined copy of a field: the join path that reaches it (`buyer.origin`). */
   joinPath?: string;
   /** On a member of a record column: the record's path (see Entity.recordPath). */
   recordPath?: string;
}

/**
 * Turn an identifier into the words a person would search with:
 * `dep_delay` -> "dep delay", `totalSales` -> "total sales".
 */
export function humanizeName(name: string): string {
   return name
      .replace(/[_\-./]+/g, " ")
      .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
      .toLowerCase()
      .replace(/\s+/g, " ")
      .trim();
}

/**
 * Separator for the composite in-memory keys below. NUL, not `|`: a
 * backtick-quoted Malloy identifier may contain `|`, so two entities could
 * collide on one key and the sync diff would silently skip a delete or a
 * re-embed. A control character cannot appear in an identifier.
 */
export const KEY_SEPARATOR = "\u0000";

/**
 * The stable key for one entity, shared by the index dedup, row identity and
 * the tool's result mapping. Pass "" for a sourceless entity. In-memory only:
 * the database keys on the three columns directly.
 */
export function entityRowKey(
   kind: string,
   source: string,
   name: string,
): string {
   return [kind, source, name].join(KEY_SEPARATOR);
}

/**
 * What a package's search index is currently doing, as the REST Package
 * resource reports it (`embeddingIndex`). The counts are the engine's entity
 * vectors (`catalog_embeddings`): while it builds, `embeddedRows` rises
 * toward `totalRows`.
 */
export interface EmbeddingIndexStatus {
   /**
    * - `lexical`: no embedding provider is configured. A mode, not a fallback.
    * - `indexing`: the index is being built (or is queued to be).
    * - `ready`: the next question is answered from the built index.
    * - `error`: the index cannot serve now; `lastError` says why.
    */
   status: "lexical" | "indexing" | "ready" | "error";
   /**
    * `cooldown`: a provider failure is waited out until `lastError.retryAt`.
    * With `lexical`, an index built before its key arrived answers lexically
    * meanwhile.
    * `credential-withheld`, with `lexical`: the embedding credential file
    * says there is no key for now. Without a reason, `lexical` means no
    * embedding provider is configured.
    */
   reason?: "cooldown" | "credential-withheld";
   lastError?: { message: string; retryAt?: string };
   totalRows: number;
   embeddedRows: number;
   totalEntities: number;
   embeddedEntities: number;
   /** Most recent write to the package's vectors (ISO 8601); absent before any. */
   lastSyncedAt?: string;
   /** The engine's own state: its build status and, once built, its build report. */
   perSource?: Record<string, unknown>;
}
