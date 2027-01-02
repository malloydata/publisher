// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the request-time LLM step and the index-time LLM steps share: a meter
 * that counts one request's chat calls and tokens, a pool that bounds how many
 * calls run at once, and the budget a sync spends.
 */

import type {
   ChatModel,
   ChatRequest,
   JsonChatRequest,
   JsonChatResult,
} from "./types";
import { DEFAULT_RETRY, type RetryPolicy } from "../../http_retry";

/**
 * How a chat call made while a person waits retries: once, after at most a
 * second, so one 429 cannot hold a get_context request for minutes (the index
 * sync keeps the model's longer ladder). A longer `Retry-After` fails at once.
 */
export const REQUEST_RETRY: RetryPolicy = {
   ...DEFAULT_RETRY,
   maxAttempts: 2,
   baseDelayMs: 250,
   maxDelayMs: 1_000,
   maxTotalDelayMs: 1_000,
};

/**
 * A gate that lets at most `concurrency` calls run through it at once; the
 * rest wait, and start in the order they arrived. Calls of different kinds
 * that share one limit go through one gate.
 */
export function concurrencyGate(
   concurrency: number,
): <R>(fn: () => Promise<R>) => Promise<R> {
   const limit = Math.max(1, concurrency);
   let running = 0;
   const waiting: Array<() => void> = [];
   return async <R>(fn: () => Promise<R>): Promise<R> => {
      if (running < limit) running++;
      // A finished call hands its slot straight to the next waiter.
      else await new Promise<void>((start) => waiting.push(start));
      try {
         return await fn();
      } finally {
         const next = waiting.shift();
         if (next) next();
         else running--;
      }
   };
}

/**
 * Run `fn` over `items` with at most `concurrency` calls in flight, results in
 * item order. The first failure stops new calls from starting, waits for the
 * ones already running, and is thrown. `shouldStop`, checked before each
 * call, stops new calls the same way without a failure.
 */
export async function runPooled<T, R>(
   items: readonly T[],
   concurrency: number,
   fn: (item: T, index: number) => Promise<R>,
   shouldStop?: () => boolean,
): Promise<R[]> {
   const out = new Array<R>(items.length);
   let next = 0;
   let failure: { error: unknown } | undefined;
   const worker = async () => {
      while (failure === undefined) {
         if (shouldStop?.()) return;
         const index = next++;
         if (index >= items.length) return;
         try {
            out[index] = await fn(items[index], index);
         } catch (error) {
            failure ??= { error };
         }
      }
   };
   await Promise.all(
      Array.from(
         { length: Math.min(Math.max(1, concurrency), items.length) },
         worker,
      ),
   );
   if (failure) throw failure.error;
   return out;
}

/**
 * The index sync has sent as many chat requests as `retrieval.llm.maxCallsPerSync`
 * allows. The step that hit it stops and reports `capped`; it is not a failure.
 */
export class SyncBudgetReached extends Error {
   constructor(readonly limit: number) {
      super(`the sync already sent its ${limit} allowed LLM requests`);
      this.name = "SyncBudgetReached";
   }
}

/**
 * The chat requests one index build may still send, shared by its LLM steps
 * (source summaries, doc parts, questions). Counts HTTP requests, so retries and
 * JSON-repair re-asks each count. A model that reports no requests (a test
 * double) counts one per job.
 */
export class SyncRequestBudget {
   private used = 0;
   /** Whether a job was refused because the limit was spent. */
   refused = false;

   constructor(readonly limit: number) {}

   /** Requests sent so far. */
   get requests(): number {
      return this.used;
   }

   get exhausted(): boolean {
      return this.used >= this.limit;
   }

   /**
    * Run one LLM job. `fn` passes the `onRequest` it is given to the chat
    * call, which reports each request before it is sent; the report throws
    * {@link SyncBudgetReached} once the limit is spent, so a request past it
    * is never sent.
    */
   async spend<T>(fn: (onRequest: () => void) => Promise<T>): Promise<T> {
      if (this.exhausted) {
         this.refused = true;
         throw new SyncBudgetReached(this.limit);
      }
      let reported = 0;
      try {
         return await fn(() => {
            if (this.exhausted) throw new SyncBudgetReached(this.limit);
            this.used += 1;
            reported += 1;
         });
      } finally {
         if (reported === 0) this.used += 1;
      }
   }
}

interface LlmUsage {
   /** HTTP requests sent to the vendor, retries and JSON repairs included. */
   calls: number;
   inputTokens: number;
   outputTokens: number;
}

/**
 * The request has already sent as many chat requests as
 * `retrieval.llm.maxCallsPerRequest` allows, and a stage tried to send one
 * more. The stage that hit it wraps this in a StageError, so the caller's
 * message names the stage.
 */
export class LlmCallLimitError extends Error {
   constructor(readonly limit: number) {
      super(
         `this request already sent the ${limit} LLM ${limit === 1 ? "request" : "requests"} that retrieval.llm.maxCallsPerRequest allows, ` +
            `and it needs another. Fix: raise retrieval.llm.maxCallsPerRequest in publisher.config.json, ` +
            `or ask with fewer search targets.`,
      );
      this.name = "LlmCallLimitError";
   }
}

/**
 * Counts the chat requests and tokens of one get_context request across every
 * stage, and refuses a request past `limit`. A request is one HTTP call
 * (retries and JSON repairs included), checked before it is sent so the one
 * that would pass the limit never goes out. Wrapped models get
 * {@link REQUEST_RETRY}.
 */
export class LlmMeter {
   private used: LlmUsage = { calls: 0, inputTokens: 0, outputTokens: 0 };

   /** `limit` of null means no ceiling. */
   constructor(
      private readonly limit: number | null = null,
      private readonly requestRetry: RetryPolicy = REQUEST_RETRY,
   ) {}

   snapshot(): LlmUsage {
      return { ...this.used };
   }

   /** Requests this call may still send, or null when there is no ceiling. */
   remaining(): number | null {
      return this.limit === null
         ? null
         : Math.max(0, this.limit - this.used.calls);
   }

   /** Count one request, or throw if the limit is already reached. Synchronous, so concurrent callers cannot slip past it. */
   private admit(): void {
      if (this.limit !== null && this.used.calls >= this.limit) {
         throw new LlmCallLimitError(this.limit);
      }
      this.used.calls += 1;
   }

   private addUsage(usage: { inputTokens?: number; outputTokens?: number }) {
      this.used.inputTokens += usage.inputTokens ?? 0;
      this.used.outputTokens += usage.outputTokens ?? 0;
   }

   /** What a metered call adds to the caller's own request. */
   private metered(req: ChatRequest): Pick<ChatRequest, "retry" | "onRequest"> {
      return {
         retry: req.retry ?? this.requestRetry,
         onRequest: () => {
            req.onRequest?.();
            this.admit();
         },
      };
   }

   /** A chat model whose requests are counted, and limited, here. */
   wrap(chat: ChatModel): ChatModel {
      return {
         provider: chat.provider,
         model: chat.model,
         complete: async (req) => {
            const result = await chat.complete({
               ...req,
               ...this.metered(req),
            });
            this.addUsage(result.usage);
            return result;
         },
         completeJson: async <T>(
            req: JsonChatRequest<T>,
         ): Promise<JsonChatResult<T>> => {
            const result = await chat.completeJson({
               ...req,
               ...this.metered(req),
            });
            this.addUsage(result.usage);
            return result;
         },
      };
   }
}
