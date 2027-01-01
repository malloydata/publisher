// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { recordLlmCall, recordLlmRetry } from "./llm_metrics";
import { EMBEDDING_BATCH_TIMEOUT_MS } from "../../settings/registry/retrieval_defaults";
import { malformedReply, type RetryPolicy, withRetry } from "../../http_retry";
import { httpFailureReason } from "./http";
import { runPooled } from "./llm_calls";
import type { EmbeddingModel, EmbedOptions, ProviderName } from "./types";
import type { EmbeddingSettings } from "../../settings/retrieval_config";

// The default lives in ../defaults so the settings registry can name it.
export { EMBEDDING_BATCH_TIMEOUT_MS };

/** Most rows one bulk (index-build) embedding request carries. */
export const MAX_BULK_EMBED_ROWS = 256;

/** Per-input character cap (matches the hosted indexing pipeline). */
export const MAX_EMBED_INPUT_CHARS = 1_024;

/**
 * Collapse whitespace (newlines confuse some embedding models) and cap the
 * length, as the hosted indexing pipeline does. Never returns an empty string:
 * providers 400 on an empty item, failing a whole package's batch. The index
 * hashes this function's output, so the hash covers exactly the text sent.
 */
export function prepareEmbeddingInput(text: string): string {
   const cleaned = text.replace(/\s+/g, " ").trim();
   const capped =
      cleaned.length > MAX_EMBED_INPUT_CHARS
         ? cleaned.slice(0, MAX_EMBED_INPUT_CHARS)
         : cleaned;
   return capped || "-";
}

/**
 * Sends one chunk of already-prepared texts as one HTTP request and returns
 * one vector per text, in order. A single attempt: retry lives above it.
 */
export type EmbedChunkFn = (
   inputs: string[],
   signal: AbortSignal,
   timeoutMs: number,
) => Promise<number[][]>;

/** Whether `v` is a non-empty vector of finite numbers. */
export function isVector(v: unknown): v is number[] {
   return (
      Array.isArray(v) &&
      v.length > 0 &&
      v.every((n) => typeof n === "number" && Number.isFinite(n))
   );
}

/** Check a vector list is one finite, non-empty numeric vector per input. */
export function checkVectors(
   vectors: unknown,
   expected: number,
   where: string,
): number[][] {
   if (!Array.isArray(vectors) || vectors.length !== expected) {
      throw malformedReply(
         "Embedding response",
         where,
         `expected ${expected} embeddings, got ${Array.isArray(vectors) ? vectors.length : "none"}`,
      );
   }
   vectors.forEach((v, i) => {
      if (!isVector(v)) {
         throw malformedReply("Embedding response", where, `bad item ${i}`);
      }
   });
   return vectors as number[][];
}

/**
 * How a vendor takes texts: at most `perRequest` in one request, and up to
 * `atOnce` requests at a time.
 */
export interface EmbedLimits {
   perRequest: number;
   atOnce: number;
}

/**
 * How many times over a bulk call fills its requests at once. More than one,
 * so that a slow request does not hold up the others; not many, since a call
 * that fails gives back none of its vectors.
 */
const ROUNDS_PER_CALL = 8;

/**
 * The shared half of every embedding model: input preparation, splitting into
 * requests, retry of each request and metrics. The vendor supplies only
 * {@link EmbedChunkFn} and its {@link EmbedLimits}.
 */
export class BatchEmbeddingModel implements EmbeddingModel {
   constructor(
      readonly provider: ProviderName,
      private readonly settings: EmbeddingSettings,
      /** See {@link EmbeddingModel.address}. */
      readonly address: string,
      private readonly limits: EmbedLimits,
      private readonly embedChunk: EmbedChunkFn,
   ) {}

   get maxBatch(): number {
      const { perRequest, atOnce } = this.limits;
      return atOnce === 1 ? perRequest : perRequest * atOnce * ROUNDS_PER_CALL;
   }

   get model(): string {
      return this.settings.model;
   }
   get dimensions(): number | undefined {
      return this.settings.dimensions;
   }
   get minSimilarity(): number {
      return this.settings.minSimilarity;
   }
   get queryPrefix(): string {
      return this.settings.queryPrefix;
   }
   get documentPrefix(): string {
      return this.settings.documentPrefix;
   }

   embed(texts: string[], options: EmbedOptions = {}): Promise<number[][]> {
      return this.embedBatch(
         texts,
         options.timeoutMs ?? EMBEDDING_BATCH_TIMEOUT_MS,
         options.retry,
      );
   }

   async embedBatch(
      texts: string[],
      timeoutMs: number,
      retry?: RetryPolicy,
   ): Promise<number[][]> {
      const started = Date.now();
      try {
         const { perRequest, atOnce } = this.limits;
         const chunks: string[][] = [];
         for (let i = 0; i < texts.length; i += perRequest) {
            chunks.push(
               texts.slice(i, i + perRequest).map(prepareEmbeddingInput),
            );
         }
         const replies = await runPooled(chunks, atOnce, (chunk) => {
            const attempt = () =>
               this.embedChunk(
                  chunk,
                  AbortSignal.timeout(timeoutMs),
                  timeoutMs,
               );
            return retry
               ? withRetry(attempt, retry, "Embedding request", () =>
                    recordLlmRetry(this.provider, "embedding"),
                 )
               : attempt();
         });
         const vectors = replies.flat();
         recordLlmCall(this.provider, "embedding", Date.now() - started);
         return vectors;
      } catch (error) {
         recordLlmCall(
            this.provider,
            "embedding",
            Date.now() - started,
            httpFailureReason(error),
         );
         throw error;
      }
   }
}
