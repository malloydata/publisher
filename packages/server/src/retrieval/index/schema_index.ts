// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { credentialDigest, noCredentialIn } from "../llm/credential_file";
import type { EmbeddingModel } from "../llm/types";
import lunr from "lunr";
import { logger } from "../../logger";
import { publicMessage } from "../../http_retry";
import {
   embeddingBatchTimeoutMs,
   embeddingCredential,
   EMBEDDING_QUERY_TIMEOUT_MS,
   MAX_BULK_EMBED_ROWS,
} from "../llm/embedding_provider";
// Shared with the package index so a query is humanized the same way
// whichever index answers it.
import { isRecordColumnType } from "../../service/connections/record_column_type";
import { humanizeName } from "./embedding_index";
import {
   PROVIDER_FAILURE_COOLDOWN_MS,
   providerKeyFor,
   sanitizeLunrQuery,
} from "../shared";
import { sha256Hex } from "../../service/address/digest";

/**
 * Ranking layer for `search_database_schema`: rank a schema's introspected
 * tables against a plain-English query, lexically by default and semantically
 * when the operator has opted in.
 *
 * Two deliberate limits:
 *
 * - **One entity per table, never per column.** A table's index text carries
 *   its column names, so "customer email" still finds `sales.customers`, but
 *   a per-column index would not fit a large warehouse without a vector
 *   database, which we do not have in-process.
 * - **Identifiers only, never values.** No row value is returned, logged or
 *   embedded (type inference over a CSV or JSON file reads its head inside
 *   the warehouse; only names and types leave). An agent that needs values
 *   runs `execute_query` against a model sharing the connection.
 *
 * So in every mode the only thing that can leave the process is names and
 * types.
 */

/** A column as introspection returns it. `type` is absent on some dialects. */
interface SchemaColumn {
   name: string;
   type?: string;
}

/** One table, the unit this module indexes and ranks. */
export interface SchemaTableEntity {
   connectionName: string;
   schemaName: string;
   /** Bare table name, the last segment of `resource`. */
   tableName: string;
   /**
    * Fully-qualified dotted path exactly as introspection produced it
    * (`schema.table`, or `catalog.schema.table` on Snowflake/Trino). It goes
    * inside a Malloy `table('...')` call, so it is never re-derived.
    */
   resource: string;
   columns: SchemaColumn[];
}

interface RankedTable extends SchemaTableEntity {
   /** Lexical BM25 score, or cosine similarity when ranked semantically. */
   score: number;
}

export type RankingMode = "lexical" | "semantic";

/**
 * Ranked hits, plus how many tables matched BEFORE the limit was applied, so
 * an agent can tell "matched 60, returned 20" from "matched exactly 20".
 */
interface RankedResult {
   hits: RankedTable[];
   matched: number;
   /**
    * True when the query carried no searchable content (empty, whitespace, or
    * only lunr operators), so an agent does not broaden a query that never ran.
    */
   emptyQuery?: boolean;
}

/**
 * Tables above this cap are not embedded; the schema stays lexical. Mirrors
 * the package index's entity cap: the first embed of a schema that large is
 * minutes of provider calls.
 */
export const MAX_INDEXED_TABLES = 5_000;

/**
 * Column names folded into a table's index text. Past a few dozen they stop
 * discriminating between tables and just dilute the vector.
 */
export const MAX_COLUMNS_IN_INDEX_TEXT = 60;

/**
 * Schemas whose vectors are kept, evicted least-recently-used past this.
 * Unbounded, a handful of large schemas would pin around a gigabyte of float
 * arrays for the process lifetime.
 */
export const MAX_CACHED_SCHEMAS = 8;

/**
 * The names among `columns` that are record members (db_utils.ts
 * columnsOfSchema): a column whose dotted name extends a record column's
 * (`delivery.city` after `delivery`, a record). A top-level column whose own
 * name holds a dot is not one, even when its prefix names another column
 * (`a.zip_code` beside an integer `a`).
 */
function recordMembers(columns: readonly SchemaColumn[]): Set<string> {
   const records = new Set(
      columns.filter((c) => isRecordColumnType(c.type)).map((c) => c.name),
   );
   const members = new Set<string>();
   for (const c of columns) {
      const parts = c.name.split(".");
      for (let i = parts.length - 1; i >= 1; i--) {
         if (records.has(parts.slice(0, i).join("."))) {
            members.add(c.name);
            break;
         }
      }
   }
   return members;
}

/**
 * At most `max` of `columns`, a table's own columns before record members,
 * in their listed order (each record's members still follow it).
 */
export function capColumns<T extends SchemaColumn>(
   columns: readonly T[],
   max: number,
): T[] {
   if (columns.length <= max) return [...columns];
   const members = recordMembers(columns);
   const own = columns.filter((c) => !members.has(c.name));
   const kept = new Set<T>(own.slice(0, max));
   for (const c of columns) {
      if (kept.size >= max) break;
      if (members.has(c.name)) kept.add(c);
   }
   return columns.filter((c) => kept.has(c));
}

/**
 * The text indexed for one table: its humanized schema and table name, then
 * its humanized column names (`orders_line_item` -> "orders line item",
 * a record member `delivery.city` -> "delivery city"), then
 * types last, since they are weak signal and would crowd out column names
 * under the provider's input cap.
 */
export function tableIndexText(entity: SchemaTableEntity): string {
   const name = humanizeName(entity.tableName) || entity.tableName;
   const schema = humanizeName(entity.schemaName) || entity.schemaName;
   // Top-level columns first, then record members (`delivery.city`), so a
   // wide record cannot push a table's own columns past the cap.
   const members = recordMembers(entity.columns);
   const columns = [
      ...entity.columns.filter((c) => !members.has(c.name)),
      ...entity.columns.filter((c) => members.has(c.name)),
   ].slice(0, MAX_COLUMNS_IN_INDEX_TEXT);
   const columnNames = columns
      .map((c) => humanizeName(c.name) || c.name)
      .filter(Boolean)
      .join(", ");
   const types = Array.from(
      new Set(
         columns.map((c) => c.type).filter((t): t is string => Boolean(t)),
      ),
   ).join(" ");
   return [schema, name, columnNames, types].filter(Boolean).join(" ");
}

/**
 * A content fingerprint over the tables' identity and shape; any table added,
 * dropped, renamed, or re-columned invalidates the embedding cache. Column
 * order is included: a reordered table is cheap to re-embed, and ignoring
 * order would need a sort on every call.
 */
export function schemaFingerprint(tables: SchemaTableEntity[]): string {
   const canonical = tables
      .map(
         (t) =>
            `${t.resource}\x00${t.columns.map((c) => `${c.name}:${c.type ?? ""}`).join(",")}`,
      )
      .sort()
      .join("");
   // Its own framing, kept: the stored embedding cache's key.
   return sha256Hex(canonical);
}

/**
 * Rank `tables` against `query` with lunr/BM25 over the same text the semantic
 * path embeds. Returns [] for an empty or operator-only query, and never
 * throws: a lunr failure is logged and degrades to no hits.
 */
export function rankLexically(
   tables: SchemaTableEntity[],
   query: string,
   limit: number,
   /** Where a built index is kept between calls, and under which key. */
   cache?: { caches: SchemaIndexCaches; key: string },
): RankedResult {
   const sanitized = sanitizeLunrQuery(query);
   if (!sanitized || tables.length === 0) return { hits: [], matched: 0 };

   const lexicalCache = cache?.caches.lexical;
   const cacheKey = cache?.key;
   const fingerprint = cacheKey ? schemaFingerprint(tables) : "";
   let cached = cacheKey ? lexicalCache?.get(cacheKey) : undefined;
   if (cached && cached.fingerprint !== fingerprint) cached = undefined;

   const byResource =
      cached?.byResource ?? new Map(tables.map((t) => [t.resource, t]));
   const index =
      cached?.index ??
      lunr(function () {
         this.ref("resource");
         this.field("text");
         // Positional metadata is unused here and roughly doubles index size.
         this.metadataWhitelist = [];
         for (const table of tables) {
            this.add({ resource: table.resource, text: tableIndexText(table) });
         }
      });
   if (lexicalCache && cacheKey && !cached) {
      lexicalCache.delete(cacheKey);
      lexicalCache.set(cacheKey, { index, byResource, fingerprint });
      while (lexicalCache.size > MAX_CACHED_SCHEMAS) {
         const oldest = lexicalCache.keys().next();
         if (oldest.done) break;
         lexicalCache.delete(oldest.value);
      }
   } else if (lexicalCache && cacheKey && cached) {
      // Mark most-recently-used.
      lexicalCache.delete(cacheKey);
      lexicalCache.set(cacheKey, cached);
   }

   let hits: lunr.Index.Result[];
   try {
      hits = index.search(sanitized);
   } catch (error) {
      logger.warn("[MCP Tool searchDatabaseSchema] lunr search failed", {
         error: error instanceof Error ? error.message : String(error),
      });
      return { hits: [], matched: 0 };
   }

   return {
      hits: hits
         .slice(0, limit)
         .map((hit) => {
            const table = byResource.get(hit.ref);
            return table ? { ...table, score: hit.score } : undefined;
         })
         .filter((t): t is RankedTable => t !== undefined),
      matched: hits.length,
   };
}

function cosineSimilarity(a: number[], b: number[]): number {
   if (a.length !== b.length || a.length === 0) return 0;
   let dot = 0;
   let magA = 0;
   let magB = 0;
   for (let i = 0; i < a.length; i++) {
      dot += a[i] * b[i];
      magA += a[i] * a[i];
      magB += b[i] * b[i];
   }
   if (magA === 0 || magB === 0) return 0;
   return dot / (Math.sqrt(magA) * Math.sqrt(magB));
}

interface VectorCacheEntry {
   /** Keyed by table resource. */
   vectors: Map<string, number[]>;
   fingerprint: string;
   providerKey: string;
}

interface LexicalCacheEntry {
   index: lunr.Index;
   byResource: Map<string, SchemaTableEntity>;
   fingerprint: string;
}

interface SchemaCooldown {
   untilMs: number;
   failedWith: string;
}

/**
 * search_database_schema's caches, in memory only, keyed by schema and
 * bounded by MAX_CACHED_SCHEMAS. The RetrievalRegistry holds the process's
 * one set.
 */
export class SchemaIndexCaches {
   /**
    * Embedded schema vectors. Deliberately NOT persisted: vectors are rebuilt
    * on cache misses, and writing a customer's warehouse identifiers to
    * disk is a separate disclosure decision.
    */
   readonly vectors = new Map<string, VectorCacheEntry>();
   /**
    * Built lunr indexes, keyed and bounded like the vectors. This is the
    * DEFAULT path, and the largest schemas (above MAX_INDEXED_TABLES) land on
    * it. Rebuilding per call blocks the event loop (roughly 180ms for 5,000
    * tables, growing linearly). Keyed by fingerprint so a changed schema
    * rebuilds.
    */
   readonly lexical = new Map<string, LexicalCacheEntry>();
   /**
    * Until when a schema whose embedding failed ranks lexically, and the
    * credential (a digest) it failed under: under another, it is tried at once.
    */
   readonly cooldowns = new Map<string, SchemaCooldown>();
}

/** Read an entry and mark it most-recently-used (Map insertion order is the LRU). */
function touchCacheEntry(
   vectorCache: Map<string, VectorCacheEntry>,
   key: string,
): VectorCacheEntry | undefined {
   const entry = vectorCache.get(key);
   if (entry) {
      vectorCache.delete(key);
      vectorCache.set(key, entry);
   }
   return entry;
}

/** Store an entry, evicting the least-recently-used until within the cap. */
function storeCacheEntry(
   vectorCache: Map<string, VectorCacheEntry>,
   key: string,
   entry: VectorCacheEntry,
): void {
   vectorCache.delete(key);
   vectorCache.set(key, entry);
   while (vectorCache.size > MAX_CACHED_SCHEMAS) {
      const oldest = vectorCache.keys().next();
      if (oldest.done) break;
      vectorCache.delete(oldest.value);
   }
}

/**
 * Drop expired cooldowns. Called when a cooldown is SET, the only regime that
 * grows this map: a persistently failing provider never reaches the success
 * path, so pruning there would let it add an entry per schema forever.
 */
function pruneCooldowns(cooldowns: Map<string, SchemaCooldown>): void {
   if (cooldowns.size <= MAX_CACHED_SCHEMAS * 4) return;
   const now = Date.now();
   for (const [k, { untilMs }] of cooldowns) {
      if (untilMs <= now) cooldowns.delete(k);
   }
}

/**
 * Rank semantically, or return null to mean "use lexical". Never throws. An
 * empty result is a real semantic answer; null means the path could not run.
 */
async function tryRankSemantically(args: {
   tables: SchemaTableEntity[];
   query: string;
   limit: number;
   provider: EmbeddingModel;
   caches: SchemaIndexCaches;
   cacheKey: string;
}): Promise<RankedResult | null> {
   const { tables, query, limit, provider, caches, cacheKey } = args;

   if (tables.length === 0) {
      // Nothing to embed. An unknown schema name (several dialects answer
      // [] rather than an error) must not take an LRU slot or spend a
      // billable query embed. null, not an empty result, so `ranking` does
      // not claim "semantic" when no embedding ran.
      return null;
   }

   if (tables.length > MAX_INDEXED_TABLES) {
      logger.warn(
         "[MCP Tool searchDatabaseSchema] Schema exceeds the semantic index cap; ranking lexically",
         { tableCount: tables.length, cap: MAX_INDEXED_TABLES },
      );
      return null;
   }

   // Read before anything is sent, so a key written while this call runs
   // counts as a change.
   const credential = credentialDigest(embeddingCredential());
   const cooldown = caches.cooldowns.get(cacheKey);
   if (
      cooldown &&
      Date.now() < cooldown.untilMs &&
      cooldown.failedWith === credential
   ) {
      return null;
   }

   const fingerprint = schemaFingerprint(tables);
   const providerKey = providerKeyFor(provider);
   let entry = touchCacheEntry(caches.vectors, cacheKey);
   // The package index's request size: its row cap, or the provider's batch
   // size when that is smaller.
   const batchSize = Math.max(
      1,
      Math.min(provider.maxBatch, MAX_BULK_EMBED_ROWS),
   );
   // Set while the table vectors are embedded, the one step whose deadline is
   // `retrieval.embedding.timeoutMs`.
   let tableDeadlineMs: number | undefined;

   try {
      if (
         !entry ||
         entry.fingerprint !== fingerprint ||
         entry.providerKey !== providerKey
      ) {
         const texts = tables.map(
            (t) => (provider.documentPrefix ?? "") + tableIndexText(t),
         );
         tableDeadlineMs = embeddingBatchTimeoutMs();
         const vectors: number[][] = [];
         for (let i = 0; i < texts.length; i += batchSize) {
            vectors.push(
               ...(await provider.embedBatch(
                  texts.slice(i, i + batchSize),
                  tableDeadlineMs,
               )),
            );
         }
         tableDeadlineMs = undefined;
         if (vectors.length !== tables.length) {
            throw new Error(
               `Embedding provider returned ${vectors.length} vectors for ${tables.length} inputs`,
            );
         }
         entry = {
            vectors: new Map(
               tables.map((t, i) => [t.resource, vectors[i]] as const),
            ),
            fingerprint,
            providerKey,
         };
         storeCacheEntry(caches.vectors, cacheKey, entry);
      }

      const [queryVector] = await provider.embedBatch(
         [(provider.queryPrefix ?? "") + query],
         EMBEDDING_QUERY_TIMEOUT_MS,
      );
      if (!queryVector) throw new Error("Empty query embedding");

      const scored: RankedTable[] = [];
      for (const table of tables) {
         const vector = entry.vectors.get(table.resource);
         if (!vector) continue;
         const score = cosineSimilarity(queryVector, vector);
         // Below the floor is dropped, so "nothing here matches" stays a
         // distinguishable answer.
         if (score >= provider.minSimilarity) scored.push({ ...table, score });
      }
      scored.sort((a, b) => b.score - a.score);
      return { hits: scored.slice(0, limit), matched: scored.length };
   } catch (error) {
      // No key in the credential file is not a provider failure: no request
      // was sent, and a key written next must be used at the next call.
      if (!noCredentialIn(error)) {
         caches.cooldowns.set(cacheKey, {
            untilMs: Date.now() + PROVIDER_FAILURE_COOLDOWN_MS,
            failedWith: credential,
         });
         pruneCooldowns(caches.cooldowns);
      }
      // The message can carry a provider body excerpt but never the API key,
      // which stays in the Authorization header.
      const message = error instanceof Error ? error.message : String(error);
      logger.warn(
         "[MCP Tool searchDatabaseSchema] Embedding failed; ranking lexically",
         {
            cacheKey,
            error: message,
            // A timeout of the table vectors is the failure a setting changes.
            // An HTTP error whose body mentions a timeout is not one.
            ...(tableDeadlineMs !== undefined &&
            /^Embedding request failed: timed out\b/.test(publicMessage(error))
               ? {
                    deadline: `${tableDeadlineMs} ms for each request of up to ${batchSize} tables (retrieval.embedding.timeoutMs)`,
                 }
               : {}),
         },
      );
      return null;
   }
}

/**
 * Rank a schema's tables against a plain-English query: semantic when a
 * provider is supplied (the caller checked the key and the schema opt-in) and
 * answers, lexical otherwise. The mode is reported so a weak result set is
 * interpretable.
 */
export async function rankTables(args: {
   tables: SchemaTableEntity[];
   query: string;
   limit: number;
   provider: EmbeddingModel | null;
   /** Where built indexes and vectors are kept between calls. */
   caches: SchemaIndexCaches;
   cacheKey: string;
}): Promise<RankedResult & { ranking: RankingMode }> {
   const { tables, query, limit, provider, caches, cacheKey } = args;

   // Checked here, not only in rankLexically: the embedding provider
   // substitutes a placeholder for empty input, so a whitespace-only query
   // would be embedded and return arbitrary tables as ranked matches.
   if (!sanitizeLunrQuery(query)) {
      // "lexical": `ranking` reports what happened, and no embedding ran.
      return { hits: [], matched: 0, ranking: "lexical", emptyQuery: true };
   }

   if (provider) {
      const semantic = await tryRankSemantically({
         tables,
         query,
         limit,
         provider,
         caches,
         cacheKey,
      });
      if (semantic !== null) return { ...semantic, ranking: "semantic" };
   }
   return {
      ...rankLexically(tables, query, limit, { caches, key: cacheKey }),
      ranking: "lexical",
   };
}
