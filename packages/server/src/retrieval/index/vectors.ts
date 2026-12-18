// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The engine's embedding rows: one per (node, facet), stored in
 * `catalog_embeddings` with the hash of the exact text embedded, and held in
 * memory as unit vectors for the search.
 *
 * Each field has one row, facet `keyphrase` (keyphrases.ts); a source has
 * none. A node's closeness to a phrase is its best row.
 *
 * The sync: a row whose text hash and embedding model match is reused,
 * everything else is embedded in batches through the configured provider, and
 * rows the package no longer wants are deleted.
 *
 * The same sync stores the value index's vectors (values_index.ts) in
 * `value_embeddings`, one row per distinct value string; `table` picks which.
 *
 * Brute force in memory rather than a scan in DuckDB: the vectors are needed
 * for every target of every request, and a few hundred thousand 512-float
 * rows is tens of megabytes.
 */

import type { EmbeddingModel } from "../llm/types";
import {
   DEFAULT_EMBEDDING_RETRY,
   embeddingBatchTimeoutMs,
   MAX_BULK_EMBED_ROWS,
   prepareEmbeddingInput,
} from "../llm/embedding_provider";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import { createHash } from "crypto";

/** Hex sha256 of a text: the content hash of an embedded row, and of a keyphrase's inputs. */
export function sha256(text: string): string {
   return createHash("sha256").update(text).digest("hex");
}

export interface VectorRow {
   node: string;
   facet: string;
   text: string;
}

/** One stored row, unit length, ready for a dot product. */
export interface Facet {
   facet: string;
   vec: Float32Array;
}

interface VectorSyncOutcome {
   vectors: Map<string, Facet[]>;
   rows: number;
   embedded: number;
   reused: number;
   deleted: number;
   /** Characters sent to the provider; a cost estimate is chars / 4 tokens. */
   charsEmbedded: number;
   dims: number;
}

function unit(v: readonly number[]): Float32Array {
   let n = 0;
   for (const x of v) n += x * x;
   const s = n > 0 ? 1 / Math.sqrt(n) : 0;
   const out = new Float32Array(v.length);
   for (let i = 0; i < v.length; i++) out[i] = v[i] * s;
   return out;
}

export function dot(a: Float32Array, b: Float32Array): number {
   const n = Math.min(a.length, b.length);
   let s = 0;
   for (let i = 0; i < n; i++) s += a[i] * b[i];
   return s;
}

/** Unit vector of a raw embedding; exported for the search, which embeds the phrase. */
export const toUnit = unit;

interface StoredRow {
   node_key: string;
   facet: string;
   content_hash: string;
   embedding_model: string;
   embedding: number[] | string;
   /** `updated_at` as epoch milliseconds. */
   updated_ms: number;
}

function parseVector(v: number[] | string): number[] {
   if (Array.isArray(v)) return v.map(Number);
   return JSON.parse(v) as number[];
}

/** An embedding failure in the vectors step, named with how far it got. */
export class VectorSyncError extends Error {
   constructor(message: string, cause: unknown) {
      super(message, { cause });
      this.name = "VectorSyncError";
   }
}

/**
 * How far a sync has got: rows (and the entities they belong to) that hold a
 * usable vector, of those the package wants.
 */
export interface VectorProgress {
   totalRows: number;
   embeddedRows: number;
   totalEntities: number;
   embeddedEntities: number;
}

/** The tables the sync writes; both have the same columns (schema.ts). */
type VectorTable = "catalog_embeddings" | "value_embeddings";

export async function syncVectors(args: {
   db: DuckDBConnection;
   provider: EmbeddingModel;
   environmentName: string;
   packageName: string;
   rows: readonly VectorRow[];
   /** Default `catalog_embeddings`. */
   table?: VectorTable;
   shouldStop?: () => boolean;
   /**
    * Called once the reusable rows are known, and after each stored batch,
    * with when a vector the package keeps was last written (undefined while
    * it keeps none).
    */
   onProgress?: (progress: VectorProgress, lastWrittenAt?: number) => void;
}): Promise<VectorSyncOutcome> {
   const { db, provider, environmentName, packageName } = args;
   const table: VectorTable = args.table ?? "catalog_embeddings";
   const prefix = provider.documentPrefix ?? "";
   // The requested vector length is part of a row's identity: a vector
   // stored under another EMBEDDING_DIMENSIONS is embedded again, never
   // reused beside query vectors of the new length.
   const dimsTag = `\u0000dims=${provider.dimensions ?? "default"}`;
   const wanted = new Map<
      string,
      VectorRow & { input: string; hash: string }
   >();
   for (const r of args.rows) {
      const input = prepareEmbeddingInput(r.text);
      wanted.set(`${r.node}\u0000${r.facet}`, {
         ...r,
         input,
         hash: sha256(prefix + input + dimsTag),
      });
   }
   const stored = await db.all<StoredRow>(
      `SELECT node_key, facet, content_hash, embedding_model, embedding,
              CAST(epoch_ms(updated_at) AS DOUBLE) AS updated_ms
       FROM ${table} WHERE environment_name = ? AND package_name = ?`,
      [environmentName, packageName],
   );
   const vectors = new Map<string, Facet[]>();
   const add = (node: string, facet: string, v: number[]) => {
      const list = vectors.get(node) ?? [];
      list.push({ facet, vec: unit(v) });
      vectors.set(node, list);
   };
   let reused = 0;
   let deleted = 0;
   let lastWrittenAt: number | undefined;
   const kept = new Set<string>();
   let dims = 0;
   for (const row of stored) {
      const key = `${row.node_key}\u0000${row.facet}`;
      const want = wanted.get(key);
      if (
         want &&
         row.content_hash === want.hash &&
         row.embedding_model === provider.model
      ) {
         const v = parseVector(row.embedding);
         if (dims === 0) dims = v.length;
         if (v.length === dims) {
            add(row.node_key, row.facet, v);
            kept.add(key);
            reused += 1;
            lastWrittenAt = Math.max(
               lastWrittenAt ?? 0,
               Number(row.updated_ms),
            );
            continue;
         }
      }
      // A build that stops (its package was replaced or removed) wants an
      // incomplete set of rows, so it deletes none: a replacement under the
      // same name reuses them.
      if (!want && !args.shouldStop?.()) {
         await db.run(
            `DELETE FROM ${table} WHERE environment_name = ? AND package_name = ? AND node_key = ? AND facet = ?`,
            [environmentName, packageName, row.node_key, row.facet],
         );
         deleted += 1;
      }
   }
   const toEmbed = [...wanted.entries()].filter(([k]) => !kept.has(k));
   let embedded = 0;
   const totalEntities = new Set([...wanted.values()].map((r) => r.node)).size;
   const progress = () =>
      args.onProgress?.(
         {
            totalRows: wanted.size,
            embeddedRows: reused + embedded,
            totalEntities,
            embeddedEntities: vectors.size,
         },
         lastWrittenAt,
      );
   progress();
   let chars = 0;
   const batchSize = Math.max(
      1,
      Math.min(provider.maxBatch, MAX_BULK_EMBED_ROWS),
   );
   const timeoutMs = embeddingBatchTimeoutMs();
   for (let i = 0; i < toEmbed.length; i += batchSize) {
      if (args.shouldStop?.()) break;
      const batch = toEmbed.slice(i, i + batchSize);
      let out: number[][];
      try {
         out = await provider.embedBatch(
            batch.map(([, r]) => prefix + r.input),
            timeoutMs,
            // The embedding retry ladder: a 500, a 429 or a timeout from the
            // vendor is retried with backoff, not a failed build.
            DEFAULT_EMBEDDING_RETRY,
         );
      } catch (error) {
         throw new VectorSyncError(
            `The ${table === "value_embeddings" ? "value vectors" : "vectors"} step failed after embedding ${embedded} of ${toEmbed.length} new rows ` +
               `(${reused} reused): ${error instanceof Error ? error.message : String(error)}. ` +
               `Each embedding request of up to ${batchSize} rows has a ${timeoutMs} ms ` +
               `deadline (retrieval.embedding.timeoutMs), and a timeout, a 429 or a 5xx is retried up to ` +
               `${DEFAULT_EMBEDDING_RETRY.maxAttempts} attempts. The rows already embedded are stored, ` +
               "so the next build embeds only the rest.",
            error,
         );
      }
      const now = new Date().toISOString();
      const params: unknown[] = [];
      batch.forEach(([, r], j) => {
         const v = out[j];
         if (dims === 0) dims = v.length;
         chars += r.input.length;
         add(r.node, r.facet, v);
         params.push(
            environmentName,
            packageName,
            r.node,
            r.facet,
            r.hash,
            provider.model,
            v.length,
            JSON.stringify(v),
            now,
         );
      });
      await db.run(
         `INSERT INTO ${table} (environment_name, package_name, node_key, facet, content_hash, embedding_model, dims, embedding, updated_at)
          VALUES ${batch.map(() => "(?, ?, ?, ?, ?, ?, ?, CAST(? AS FLOAT[]), ?)").join(", ")}
          ON CONFLICT (environment_name, package_name, node_key, facet) DO UPDATE SET
            content_hash = EXCLUDED.content_hash, embedding_model = EXCLUDED.embedding_model,
            dims = EXCLUDED.dims, embedding = EXCLUDED.embedding, updated_at = EXCLUDED.updated_at`,
         params,
      );
      embedded += batch.length;
      lastWrittenAt = Date.parse(now);
      progress();
   }
   return {
      vectors,
      rows: wanted.size,
      embedded,
      reused,
      deleted,
      charsEmbedded: chars,
      dims,
   };
}

/**
 * Best dot product of `q` against a node's rows, and which facet gave it. A
 * row of another length is from another embedding setting and is skipped:
 * its dot product with `q` means nothing.
 */
export function bestFacet(
   q: Float32Array,
   facets: readonly Facet[] | undefined,
): { score: number; facet: string } | undefined {
   let best: Facet | undefined;
   let bestScore = -Infinity;
   for (const f of facets ?? []) {
      if (f.vec.length !== q.length) continue;
      const s = dot(q, f.vec);
      if (s > bestScore) {
         bestScore = s;
         best = f;
      }
   }
   return best ? { score: bestScore, facet: best.facet } : undefined;
}
