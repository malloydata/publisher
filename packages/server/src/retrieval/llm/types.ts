// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The provider layer: one interface for chat models and one for embedding
 * models, with an adapter per vendor behind each. Callers see only these
 * types, never a vendor.
 */

import type { RetryPolicy } from "../../http_retry";

import type { ProviderName } from "../../settings/registry/provider_names";

export {
   EMBEDDING_PROVIDER_NAMES,
   PROVIDER_NAMES,
   type ProviderName,
} from "../../settings/registry/provider_names";

export interface ChatUsage {
   inputTokens?: number;
   outputTokens?: number;
}

export interface ChatRequest {
   system?: string;
   prompt: string;
   maxTokens?: number;
   signal?: AbortSignal;
   /**
    * Replaces the model's own retry policy for this call. A caller with a
    * person waiting passes a short one; the index sync keeps the model's.
    */
   retry?: RetryPolicy;
   /**
    * Called before every HTTP request this call sends: the first attempt, each
    * retry and the re-ask that repairs a JSON reply. It may throw to refuse
    * the request, which is how a spend ceiling stops one before it is sent.
    * A model that sends no HTTP (a test double) calls it once per call.
    */
   onRequest?: () => void;
}

export interface ChatResult {
   text: string;
   usage: ChatUsage;
}

export interface JsonChatRequest<T> extends ChatRequest {
   /** Throws, with a message a model can act on, when the value is wrong. */
   validate: (value: unknown) => T;
}

export interface JsonChatResult<T> {
   value: T;
   usage: ChatUsage;
   /** True when the first reply was not usable JSON and the one re-ask fixed it. */
   repaired?: boolean;
}

export interface ChatModel {
   readonly provider: ProviderName;
   readonly model: string;
   complete(req: ChatRequest): Promise<ChatResult>;
   completeJson<T>(req: JsonChatRequest<T>): Promise<JsonChatResult<T>>;
}

export interface EmbedOptions {
   timeoutMs?: number;
   retry?: RetryPolicy;
}

export interface EmbeddingModel {
   readonly provider: ProviderName;
   readonly model: string;
   /** Requested vector length; undefined means the vendor's default. */
   readonly dimensions: number | undefined;
   /** Most texts one HTTP request carries. */
   readonly maxBatch: number;
   /** Cosine-similarity floor for this model's vectors. */
   readonly minSimilarity: number;
   /** Text put before a search query / before indexed text. Default ''. */
   readonly queryPrefix: string;
   readonly documentPrefix: string;
   embed(texts: string[], options?: EmbedOptions): Promise<number[][]>;
   /** Same as {@link embed} with a required timeout; the index's call shape. */
   embedBatch(
      texts: string[],
      timeoutMs: number,
      retry?: RetryPolicy,
   ): Promise<number[][]>;
}

/** What `retrieval.llm` resolves to, with the API key from `LLM_API_KEY`. */
export interface LlmSettings {
   provider: ProviderName;
   model: string;
   baseUrl?: string;
   projectId?: string;
   location?: string;
   apiKey?: string;
   timeoutMs: number;
   concurrency: number;
   maxCallsPerSync: number;
   maxCallsPerRequest: number;
   /**
    * A credential file whose key, base URL and headers are read at each call
    * and win over `apiKey` and `baseUrl` (./credential_file.ts).
    */
   credentialFile?: string;
   /** Extra request headers; they never replace one the client sets. */
   headers?: Record<string, string>;
}

/** What `retrieval.embedding` resolves to, with the key from `EMBEDDING_API_KEY`. */
export interface EmbeddingSettings {
   provider: ProviderName;
   model: string;
   dimensions?: number;
   baseUrl?: string;
   projectId?: string;
   location?: string;
   apiKey?: string;
   minSimilarity: number;
   queryPrefix: string;
   documentPrefix: string;
   /**
    * A credential file whose key, base URL and headers are read at each call
    * and win over `apiKey` and `baseUrl` (./credential_file.ts).
    */
   credentialFile?: string;
   /** Extra request headers; they never replace one the client sets. */
   headers?: Record<string, string>;
}

export type FetchFn = typeof fetch;

/** Test seams shared by every adapter. */
export interface ProviderDeps {
   fetchFn?: FetchFn;
   retry?: RetryPolicy;
   /** Vertex only: returns an OAuth access token. Defaults to Application Default Credentials. */
   getAccessToken?: () => Promise<string>;
}
