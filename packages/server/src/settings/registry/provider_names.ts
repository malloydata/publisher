// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The provider names, in a module that imports nothing, so the settings
 * registry can type `retrieval.llm.provider` and `retrieval.embedding.provider`
 * with them without importing the retrieval code (see import_cycles.spec.ts).
 * retrieval/llm/types.ts re-exports them. The default base URL of the
 * OpenAI-protocol providers is here for the same reason: config.ts resolves
 * `retrieval.llm.baseUrl` with it.
 */

/** Every provider name a config file may use. */
export const PROVIDER_NAMES = [
   "openai",
   "openai-compatible",
   "ollama",
   "anthropic",
   "google",
   "vertex",
] as const;
export type ProviderName = (typeof PROVIDER_NAMES)[number];

/** Providers that can serve embeddings (Anthropic has no embeddings API). */
export const EMBEDDING_PROVIDER_NAMES = [
   "openai",
   "openai-compatible",
   "ollama",
   "google",
   "vertex",
] as const;

const OPENAI_BASE_URL = "https://api.openai.com/v1";
const OLLAMA_BASE_URL = "http://localhost:11434/v1";

/** The default base URL for a provider that speaks this protocol, if it has one. */
export function defaultOpenAiBaseUrl(
   provider: ProviderName,
): string | undefined {
   if (provider === "openai") return OPENAI_BASE_URL;
   if (provider === "ollama") return OLLAMA_BASE_URL;
   return undefined;
}
