// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The engine's embedding rows: one per (node, facet), held in memory as unit
 * vectors for the search, and stored once per text and embedding model
 * (storage/derived_store.ts, kind `vector`).
 *
 * Facets: `derived` (the node's derived text, see derived_text.ts), `q1` to
 * `q3` (generated questions) and `values` (the value list its doc gives). A
 * node's closeness to a phrase is its best row.
 *
 * The sync: a stored vector is found by a key made of the text and of
 * everything that embedded it (service/address/derived_keys.ts), so one that
 * is found is current. Every other text is embedded in batches through the
 * configured provider, each batch saved as it returns. A vector the package no
 * longer wants is kept for a while, for a version that comes back.
 *
 * The same sync stores the value index's vectors (values_index.ts) as kind
 * `value_vector`. Those go as soon as they are not wanted: they are made from
 * the database's data.
 *
 * Brute force in memory rather than a scan in DuckDB: the vectors are needed
 * for every target of every request, and a few hundred thousand 512-float
 * rows is tens of megabytes.
 */

import { createEventLoopYielder } from "../../service/core/event_loop_yield";
import { NotStoredError, type StoredOnly } from "./stored_only";
import type { EmbeddingModel } from "../llm/types";
import {
   DEFAULT_EMBEDDING_RETRY,
   embeddingBatchTimeoutMs,
   MAX_BULK_EMBED_ROWS,
   prepareEmbeddingInput,
} from "../llm/embedding_provider";
import {
   type DerivedStore,
   UNWANTED_KEPT_MS,
} from "../../storage/derived_store";
import { vectorKey } from "../../service/address/derived_keys";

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
   /** Who made them ({@link EmbeddingModel.address}). */
   address: string;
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

/** A vector as a payload: its 32-bit floats, little-endian as every machine this runs on is. */
function vectorPayload(v: readonly number[]): Uint8Array {
   return new Uint8Array(new Float32Array(v).buffer);
}

function readVectorPayload(payload: Uint8Array): number[] {
   // Copied: a Float32Array needs an aligned start.
   const bytes = Uint8Array.from(payload);
   return Array.from(
      new Float32Array(bytes.buffer, 0, Math.floor(bytes.length / 4)),
   );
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

export async function syncVectors(args: {
   derived: DerivedStore;
   provider: EmbeddingModel;
   environmentName: string;
   packageName: string;
   rows: readonly VectorRow[];
   /** Default `vector`. */
   kind?: "vector" | "value_vector";
   shouldStop?: () => boolean;
   storedOnly?: StoredOnly;
   /**
    * Called once the reusable rows are known, and after each stored batch,
    * with when a vector the package keeps was last written (undefined while
    * it keeps none).
    */
   onProgress?: (progress: VectorProgress, lastWrittenAt?: number) => void;
}): Promise<VectorSyncOutcome> {
   const { derived, provider } = args;
   const owner = {
      environmentName: args.environmentName,
      packageName: args.packageName,
   };
   const kind = args.kind ?? "vector";
   const prefix = provider.documentPrefix ?? "";
   const made = {
      provider: provider.provider,
      address: provider.address,
      model: provider.model,
      dimensions: provider.dimensions,
      documentPrefix: prefix,
   };
   // One entry per text, with every (node, facet) that reads it.
   const wanted = new Map<
      string,
      { input: string; nodes: Set<string>; rows: number }
   >();
   const seen = new Set<string>();
   const facets: { node: string; facet: string; key: string }[] = [];
   const yielder = createEventLoopYielder();
   for (const r of args.rows) {
      await yielder.maybeYield();
      const id = `${r.node}\u0000${r.facet}`;
      if (seen.has(id)) continue;
      seen.add(id);
      const input = prepareEmbeddingInput(r.text);
      const key = vectorKey(made, input);
      const entry = wanted.get(key) ?? { input, nodes: new Set(), rows: 0 };
      entry.nodes.add(r.node);
      entry.rows++;
      wanted.set(key, entry);
      facets.push({ node: r.node, facet: r.facet, key });
   }
   const vecs = new Map<string, Float32Array>();
   const covered = new Set<string>();
   const add = (key: string, v: number[]) => {
      vecs.set(key, unit(v));
      for (const node of wanted.get(key)!.nodes) covered.add(node);
   };
   let reused = 0;
   let lastWrittenAt: number | undefined;
   let dims = 0;
   for (const row of await derived.rows(owner, kind)) {
      await yielder.maybeYield();
      const want = wanted.get(row.key);
      if (!want) continue;
      const v = readVectorPayload(row.payload);
      if (dims === 0) dims = v.length;
      if (v.length === 0 || v.length !== dims) continue;
      add(row.key, v);
      reused += want.rows;
      lastWrittenAt = Math.max(lastWrittenAt ?? 0, row.writtenAt);
   }
   const toEmbed = [...wanted.entries()].filter(([k]) => !vecs.has(k));
   if (args.storedOnly && toEmbed.length > 0) throw new NotStoredError(kind);
   const rowsToEmbed = seen.size - reused;
   let embedded = 0;
   const totalEntities = new Set(args.rows.map((r) => r.node)).size;
   const progress = () =>
      args.onProgress?.(
         {
            totalRows: seen.size,
            embeddedRows: reused + embedded,
            totalEntities,
            embeddedEntities: covered.size,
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
         // A credential file can move it: vectors from another address have
         // other keys. A call settles its address as it starts.
         if (provider.address !== made.address) {
            throw new Error(
               "the embedding address changed while the index was being built",
            );
         }
         out = await provider.embedBatch(
            batch.map(([, r]) => prefix + r.input),
            timeoutMs,
            // The embedding retry ladder: a 500, a 429 or a timeout from the
            // vendor is retried with backoff, not a failed build.
            DEFAULT_EMBEDDING_RETRY,
         );
      } catch (error) {
         throw new VectorSyncError(
            `The ${kind === "value_vector" ? "value vectors" : "vectors"} step failed after embedding ${embedded} of ${rowsToEmbed} new rows ` +
               `(${reused} reused): ${error instanceof Error ? error.message : String(error)}. ` +
               `Each embedding request of up to ${batchSize} rows has a ${timeoutMs} ms ` +
               `deadline (retrieval.embedding.timeoutMs), and a timeout, a 429 or a 5xx is retried up to ` +
               `${DEFAULT_EMBEDDING_RETRY.maxAttempts} attempts. The rows already embedded are stored, ` +
               "so the next build embeds only the rest.",
            error,
         );
      }
      const now = Date.now();
      const rows = batch.map(([key, r], j) => {
         const v = out[j];
         if (dims === 0) dims = v.length;
         chars += r.input.length;
         add(key, v);
         embedded += r.rows;
         return { key, payload: vectorPayload(v) };
      });
      await derived.save(owner, kind, rows, now);
      lastWrittenAt = now;
      progress();
   }
   // In the order asked for, so an index is the same however much was reused.
   const vectors = new Map<string, Facet[]>();
   for (const { node, facet, key } of facets) {
      await yielder.maybeYield();
      const vec = vecs.get(key);
      if (!vec) continue;
      const list = vectors.get(node) ?? [];
      list.push({ facet, vec });
      vectors.set(node, list);
   }
   const deleteUnwanted = () =>
      derived.deleteUnwanted(
         owner,
         kind,
         wanted.keys(),
         kind === "value_vector" ? undefined : UNWANTED_KEPT_MS,
      );
   args.storedOnly?.deletes.push(deleteUnwanted);
   // A build that stops (its package was replaced or removed) may hold an
   // older set of texts, so it deletes none.
   const deleted =
      args.storedOnly || args.shouldStop?.() ? 0 : await deleteUnwanted();
   return {
      vectors,
      rows: seen.size,
      embedded,
      reused,
      deleted,
      charsEmbedded: chars,
      dims,
      address: made.address,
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
