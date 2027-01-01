// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { EmbeddingProvider } from "./openai_embedding";
import { ANTHROPIC_BASE_URL, AnthropicChat } from "./anthropic";
import { ChatModelImpl, type RawChat, type RawChatRequest } from "./chat_model";
import { FailureCooldown } from "./cooldown";
import {
   credentialDigest,
   credentialStatus,
   type CredentialStatus,
   NoCredentialError,
} from "./credential_file";
import { BatchEmbeddingModel } from "./embedding_http";
import {
   GEMINI_BASE_URL,
   GEMINI_EMBED_MAX_BATCH,
   GeminiChat,
   geminiEmbedChunk,
} from "./google";
import { OpenAiCompatibleChat } from "./openai_compatible";
import { defaultOpenAiBaseUrl } from "../../settings/registry/provider_names";
import { HttpRequestError, type RetryPolicy } from "../../http_retry";
import {
   EMBEDDING_PROVIDER_NAMES,
   type ChatModel,
   type ChatResult,
   type EmbeddingModel,
   type EmbedOptions,
   type ProviderDeps,
} from "./types";
import type {
   EmbeddingSettings,
   LlmSettings,
} from "../../settings/retrieval_config";
import {
   adcAccessToken,
   vertexEmbedLimits,
   VertexChat,
   vertexEmbedChunk,
} from "./vertex";

/**
 * Vertex's address in a stored vector's key. Its models are the vendor's own,
 * so the region and the project, which only say who is billed and where it
 * runs, are left out.
 */
const VERTEX_ADDRESS = "https://aiplatform.googleapis.com";

function trimSlash(url: string): string {
   return url.replace(/\/+$/, "");
}

function requireKey(
   apiKey: string | undefined,
   provider: string,
   env: string,
): string {
   if (!apiKey) {
      throw new Error(
         `Provider "${provider}" needs an API key. Fix: set ${env} in the server's environment.`,
      );
   }
   return apiKey;
}

function requireVertex(
   s: { projectId?: string; location?: string },
   key: string,
): { projectId: string; location: string } {
   if (!s.projectId || !s.location) {
      throw new Error(
         `Invalid ${key}: provider "vertex" needs projectId and location. ` +
            `Fix: "${key}": { "provider": "vertex", "projectId": "my-project", "location": "us-central1" }`,
      );
   }
   return { projectId: s.projectId, location: s.location };
}

function openAiBase(
   settings: { provider: LlmSettings["provider"]; baseUrl?: string },
   key: string,
): string {
   const base = settings.baseUrl ?? defaultOpenAiBaseUrl(settings.provider);
   if (!base) {
      throw new Error(
         `Invalid ${key}.baseUrl: provider "${settings.provider}" needs one. ` +
            `Fix: set ${key}.baseUrl to the server's /v1 URL.`,
      );
   }
   return trimSlash(base);
}

/**
 * Build the chat model for resolved `retrieval.llm` settings. With a
 * credential file, the key, base URL and headers are read from it at each
 * call (see {@link CredentialFileChat}), so one model serves across a
 * key change; its cooldown holds only under the credential that failed.
 */
export function createChatModel(
   settings: LlmSettings,
   deps: ProviderDeps = {},
): ChatModel {
   const file = settings.credentialFile;
   const raw: RawChat = file
      ? new CredentialFileChat(settings, file, deps)
      : createRawChat(settings, deps);
   return new ChatModelImpl(settings.provider, settings.model, raw, {
      timeoutMs: settings.timeoutMs,
      retry: deps.retry,
      ...(file
         ? {
              cooldown: new FailureCooldown(
                 settings.provider,
                 undefined,
                 undefined,
                 undefined,
                 () => credentialDigest(fileStatus(settings, file, "llm")),
              ),
           }
         : {}),
   });
}

/** One vendor's chat client for settings that carry their key. */
function createRawChat(settings: LlmSettings, deps: ProviderDeps): RawChat {
   const fetchFn = deps.fetchFn ?? fetch;
   const headers = settings.headers ?? {};
   let raw: RawChat;
   switch (settings.provider) {
      case "openai":
      case "openai-compatible":
      case "ollama":
         raw = new OpenAiCompatibleChat(
            settings.provider,
            settings.model,
            openAiBase(settings, "retrieval.llm"),
            settings.apiKey,
            fetchFn,
            headers,
         );
         break;
      case "anthropic":
         raw = new AnthropicChat(
            settings.model,
            trimSlash(settings.baseUrl ?? ANTHROPIC_BASE_URL),
            requireKey(
               settings.apiKey,
               "anthropic",
               "PUBLISHER_RETRIEVAL_LLM_API_KEY",
            ),
            fetchFn,
            headers,
         );
         break;
      case "google":
         raw = new GeminiChat(
            settings.model,
            trimSlash(settings.baseUrl ?? GEMINI_BASE_URL),
            requireKey(
               settings.apiKey,
               "google",
               "PUBLISHER_RETRIEVAL_LLM_API_KEY",
            ),
            fetchFn,
            headers,
         );
         break;
      case "vertex": {
         const { projectId, location } = requireVertex(
            settings,
            "retrieval.llm",
         );
         raw = new VertexChat(
            settings.model,
            projectId,
            location,
            deps.getAccessToken ?? adcAccessToken(),
            fetchFn,
         );
         break;
      }
   }
   return raw;
}

/** What `file` lets a call under `settings` use, now. */
function fileStatus(
   settings: LlmSettings | EmbeddingSettings,
   file: string,
   label: "llm" | "embedding",
): CredentialStatus {
   return credentialStatus(file, label, {
      fallbackKey: settings.apiKey,
      keyless: settings.provider === "ollama",
   });
}

/**
 * The settings a call sends with: the credential file's key, base URL and
 * headers over the configured ones. Throws {@link NoCredentialError} when the
 * file holds no key the call can use.
 */
function withFileCredential<S extends LlmSettings | EmbeddingSettings>(
   settings: S,
   file: string,
   label: "llm" | "embedding",
): S {
   const status = fileStatus(settings, file, label);
   if (status.state !== "live") throw new NoCredentialError(label, status);
   return {
      ...settings,
      credentialFile: undefined,
      apiKey: status.apiKey,
      baseUrl: status.baseUrl ?? settings.baseUrl,
      headers: status.headers,
   };
}

/**
 * A refused key (401, 403) whose message points at the file the key came
 * from, rather than at the variable a configured key would have come from.
 * Any other error is returned as it is.
 */
function namingTheFile(error: unknown, label: "llm" | "embedding"): unknown {
   if (
      !(error instanceof HttpRequestError) ||
      (error.status !== 401 && error.status !== 403)
   ) {
      return error;
   }
   const check = `authentication failed; check the key in the file named by retrieval.${label}.credentialFile`;
   const point = (message: string) =>
      message.replace(/authentication failed; check .*$/, check);
   return new HttpRequestError(
      point(error.message),
      error.status,
      error.retryable,
      error.retryAfterMs,
      error.publicMessage === undefined
         ? undefined
         : point(error.publicMessage),
   );
}

/**
 * The client a credential file's current content builds, rebuilt only when
 * that content changes. Keyed on the resolved settings, held in memory only.
 */
class ClientByCredential<S, C> {
   private current: { fingerprint: string; client: C } | null = null;
   constructor(private readonly build: (settings: S) => C) {}

   for(settings: S): C {
      const fingerprint = JSON.stringify(settings);
      if (this.current?.fingerprint !== fingerprint) {
         this.current = { fingerprint, client: this.build(settings) };
      }
      return this.current.client;
   }
}

/**
 * A chat client whose key, base URL and headers come from a credential file,
 * read at each request (a stat, and a parse only when the file changed).
 * With no key there, a request throws {@link NoCredentialError} before
 * anything is sent.
 */
class CredentialFileChat implements RawChat {
   private readonly clients: ClientByCredential<LlmSettings, RawChat>;

   constructor(
      private readonly settings: LlmSettings,
      private readonly file: string,
      deps: ProviderDeps,
   ) {
      this.clients = new ClientByCredential((s) => createRawChat(s, deps));
   }

   async send(req: RawChatRequest): Promise<ChatResult> {
      const resolved = withFileCredential(this.settings, this.file, "llm");
      try {
         return await this.clients.for(resolved).send(req);
      } catch (error) {
         throw namingTheFile(error, "llm");
      }
   }
}

/**
 * An embedding model whose key, base URL and headers come from a credential
 * file, read at each call. Its model, width and prefixes are the configured
 * ones and never change with the file, so vectors stored under one key are
 * reused under the next. With no key there, a call throws
 * {@link NoCredentialError} before anything is sent.
 */
class CredentialFileEmbeddingModel implements EmbeddingModel {
   readonly provider: EmbeddingModel["provider"];
   readonly model: string;
   readonly dimensions: number | undefined;
   readonly maxBatch: number;
   readonly minSimilarity: number;
   readonly queryPrefix: string;
   readonly documentPrefix: string;
   private readonly clients: ClientByCredential<
      EmbeddingSettings,
      EmbeddingModel
   >;

   constructor(
      private readonly settings: EmbeddingSettings,
      private readonly file: string,
      deps: ProviderDeps,
   ) {
      this.clients = new ClientByCredential((s) =>
         createEmbeddingModel(s, deps),
      );
      // The shape (batch size, width) is the provider's, not the key's: a
      // client built with a stand-in key reports it and sends nothing.
      const shape = createEmbeddingModel(
         {
            ...settings,
            credentialFile: undefined,
            apiKey: settings.apiKey ?? "unused",
         },
         deps,
      );
      this.provider = shape.provider;
      this.model = shape.model;
      this.dimensions = shape.dimensions;
      this.maxBatch = shape.maxBatch;
      this.minSimilarity = shape.minSimilarity;
      this.queryPrefix = shape.queryPrefix;
      this.documentPrefix = shape.documentPrefix;
   }

   /** Throws {@link NoCredentialError} while the file holds no key, as a call does. */
   get address(): string {
      return this.client().address;
   }

   private client(): EmbeddingModel {
      return this.clients.for(
         withFileCredential(this.settings, this.file, "embedding"),
      );
   }

   async embed(texts: string[], options?: EmbedOptions): Promise<number[][]> {
      const client = this.client();
      try {
         return await client.embed(texts, options);
      } catch (error) {
         throw namingTheFile(error, "embedding");
      }
   }

   async embedBatch(
      texts: string[],
      timeoutMs: number,
      retry?: RetryPolicy,
   ): Promise<number[][]> {
      const client = this.client();
      try {
         return await client.embedBatch(texts, timeoutMs, retry);
      } catch (error) {
         throw namingTheFile(error, "embedding");
      }
   }
}

/**
 * Build the embedding model for resolved `retrieval.embedding` settings. The
 * OpenAI-style providers are served by {@link EmbeddingProvider}. With a
 * credential file, see {@link CredentialFileEmbeddingModel}.
 */
export function createEmbeddingModel(
   settings: EmbeddingSettings,
   deps: ProviderDeps = {},
): EmbeddingModel {
   if (settings.credentialFile) {
      return new CredentialFileEmbeddingModel(
         settings,
         settings.credentialFile,
         deps,
      );
   }
   switch (settings.provider) {
      case "openai":
      case "openai-compatible":
      case "ollama":
         return new EmbeddingProvider(
            {
               provider: settings.provider,
               // Ollama and some gateways ignore the key but the header is
               // still sent; a placeholder keeps the request well formed.
               apiKey: settings.apiKey ?? settings.provider,
               model: settings.model,
               baseUrl: openAiBase(settings, "retrieval.embedding"),
               dimensions: settings.dimensions,
               minSimilarity: settings.minSimilarity,
               queryPrefix: settings.queryPrefix,
               documentPrefix: settings.documentPrefix,
               ...(settings.headers ? { headers: settings.headers } : {}),
            },
            deps.fetchFn,
         );
      case "google":
         return new BatchEmbeddingModel(
            "google",
            settings,
            trimSlash(settings.baseUrl ?? GEMINI_BASE_URL),
            { perRequest: GEMINI_EMBED_MAX_BATCH, atOnce: 1 },
            geminiEmbedChunk({
               model: settings.model,
               baseUrl: trimSlash(settings.baseUrl ?? GEMINI_BASE_URL),
               apiKey: requireKey(
                  settings.apiKey,
                  "google",
                  "PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY",
               ),
               dimensions: settings.dimensions,
               fetchFn: deps.fetchFn ?? fetch,
               ...(settings.headers ? { headers: settings.headers } : {}),
            }),
         );
      case "vertex": {
         const { projectId, location } = requireVertex(
            settings,
            "retrieval.embedding",
         );
         return new BatchEmbeddingModel(
            "vertex",
            settings,
            VERTEX_ADDRESS,
            vertexEmbedLimits(settings.model),
            vertexEmbedChunk({
               model: settings.model,
               projectId,
               location,
               dimensions: settings.dimensions,
               getAccessToken: deps.getAccessToken ?? adcAccessToken(),
               fetchFn: deps.fetchFn ?? fetch,
            }),
         );
      }
      case "anthropic":
         throw new Error(
            `Invalid retrieval.embedding.provider: "anthropic" has no embeddings API. ` +
               `Fix: use one of ${EMBEDDING_PROVIDER_NAMES.join(", ")}.`,
         );
   }
}
