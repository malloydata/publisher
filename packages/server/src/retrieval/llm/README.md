# retrieval/llm

## Purpose

The provider layer: one interface for chat models (`ChatModel`) and one for embedding models (`EmbeddingModel`), with an adapter per vendor behind each. Retrieval uses chat for doc splitting, questions and source summaries at index time, and for the judge at request time. It uses embeddings for the index vectors and for the search text. Callers see only the interfaces in [`types.ts`](types.ts), never a vendor.

It also holds what every call shares: retries and cooldown, JSON parsing of replies, credential files, the call budgets and concurrency pool, the index-time LLM cache, and vendor telemetry.

It does not decide what to ask; the callers in [`../index/`](../index/README.md) and [`../search/`](../search/README.md) do, and the default instructions are in [`prompts/`](prompts/README.md). It does not resolve settings from the environment: `getLlmSettings` and `getEmbeddingSettings` in `src/config.ts` do, and [`../config.ts`](../config.ts) validates the `retrieval` block. The provider list itself is `settings/registry/provider_names.ts`. Operator docs: [docs/configuration.md, "Providers and the retrieval settings"](../../../../../docs/configuration.md#providers-and-the-retrieval-settings) and ["Credentials from a file"](../../../../../docs/configuration.md#credentials-from-a-file).

## Interface

- [`types.ts`](types.ts): `ChatModel`, `EmbeddingModel`, `ChatRequest`, `JsonChatRequest`, `LlmSettings`, `EmbeddingSettings`, `ProviderDeps`, and the re-exported provider names. Imported across retrieval, by `src/config.ts` and by `test_helpers/`.
- [`registry.ts`](registry.ts): `createChatModel(settings)` and `createEmbeddingModel(settings)`, the factories that pick the vendor adapter.
- [`chat_model_slot.ts`](chat_model_slot.ts): `ChatModelSlot`, the chat model in force, held by [`../registry.ts`](../registry.ts) and read by `../index/source_summaries.ts`.
- [`embedding_provider.ts`](embedding_provider.ts): `getEmbeddingProvider`, `embeddingConfigured`, `embeddingCredential`, `withEmbeddingRetry` and the embedding timeouts. Used by `../index/`, `../search/`, `mcp/tools/search_database_schema_tool.ts` and `test_helpers/`.
- [`llm_calls.ts`](llm_calls.ts): `LlmMeter` (one request's call and token count, and its `LlmCallLimitError`), `SyncRequestBudget` (an index build's spend ceiling), `runPooled` and `concurrencyGate`, and `REQUEST_RETRY` for calls a person waits on. Used by `../index/` and `../search/`.
- [`llm_cache.ts`](llm_cache.ts): `generateCached`, the content cache for index-time chat output, and `sha256`. Used by `../index/doc_parts.ts` and `../index/questions.ts`; `../index/vectors.ts` uses its `sha256`.
- [`credential_file.ts`](credential_file.ts): `readCredentialFile`, `credentialStatus`, `NoCredentialError`. Used by `../index/` and `../search/engine.ts`.
- [`json.ts`](json.ts): `parseAndValidate` and `LlmJsonError`. Used by `../search/rerank.ts`.
- [`openai_compatible.ts`](openai_compatible.ts): `defaultOpenAiBaseUrl` is also read by `src/config.ts`.

## Domain model

- **`ChatModel`**: `provider`, `model`, `complete(req)` and `completeJson(req)`. **`EmbeddingModel`**: `provider`, `model`, `dimensions`, `maxBatch`, `minSimilarity`, `queryPrefix`, `documentPrefix`, `embed(texts)` and `embedBatch(texts, timeoutMs)`.
- **`LlmSettings`** and **`EmbeddingSettings`**: what `retrieval.llm` and `retrieval.embedding` resolve to, with the key, an optional `credentialFile` and extra `headers`. `LlmSettings` also carries `timeoutMs`, `concurrency`, `maxCallsPerSync` and `maxCallsPerRequest`.
- **Credential file** ([`credential_file.ts`](credential_file.ts)): a JSON file with `apiKey` (or `null` and a `reason`), `baseUrl` and `headers`, read at call time so a rotated key needs no restart. `credentialStatus` reports whether it holds a key now.
- **`FailureCooldown`** ([`cooldown.ts`](cooldown.ts)): after a run of failed calls, refuse calls for a window (`ProviderCooldownError`). A success resets it.
- The providers are `openai`, `openai-compatible`, `ollama`, `anthropic`, `google` and `vertex`. Anthropic has no embeddings API, so it is chat only.

## Architecture

Chat: each vendor has a `RawChat` (one HTTP attempt): [`openai_compatible.ts`](openai_compatible.ts) (OpenAI, Ollama and compatible endpoints), [`anthropic.ts`](anthropic.ts), [`google.ts`](google.ts) (Gemini) and [`vertex.ts`](vertex.ts) (Application Default Credentials). [`chat_model.ts`](chat_model.ts) wraps a `RawChat` as `ChatModelImpl`, adding retry, the cooldown, JSON extraction with one re-ask, and metrics.

Embeddings: [`embedding_http.ts`](embedding_http.ts) holds `BatchEmbeddingModel`, which adds batching, input capping, vector checks, retry and metrics over a vendor's chunk function. [`openai_embedding.ts`](openai_embedding.ts) is the OpenAI-compatible client (`EmbeddingProvider`); Gemini and Vertex supply their own chunk functions.

With a credential file, [`registry.ts`](registry.ts) wraps the client so the key, base URL and headers are read at each call, and one model, with its cooldown, serves across a key change. [`http.ts`](http.ts) is the shared JSON POST: headers from a credential file never replace the client's own or `Authorization`, and secrets are scrubbed from error text.

Caching: [`chat_model_slot.ts`](chat_model_slot.ts) and `getEmbeddingProvider` cache the model on a settings fingerprint, so a settings change is seen on the next call. [`llm_cache.ts`](llm_cache.ts) stores index-time output in the `doc_parts` and `node_questions` tables, reused only while the input hash, prompt hash and model all match.

Concurrency and spend: `runPooled` bounds calls in flight to `retrieval.llm.concurrency`. `SyncRequestBudget` caps calls per index build (`maxCallsPerSync`); `LlmMeter` caps calls per `get_context` request (`maxCallsPerRequest`). [`llm_metrics.ts`](llm_metrics.ts) records calls, retries, tokens and JSON repairs with bounded labels.

Dependencies in: `src/config.ts`, [`../config.ts`](../config.ts), `http_retry`, `telemetry`, `settings/registry/`, `storage/duckdb`. Dependencies out: [`../index/`](../index/README.md), [`../search/`](../search/README.md), [`../registry.ts`](../registry.ts), `src/config.ts`, `mcp/tools/search_database_schema_tool.ts`, `test_helpers/`.

## Where to start reading

1. [`types.ts`](types.ts): the two interfaces and the settings.
2. [`registry.ts`](registry.ts): how settings become a model.
3. [`chat_model.ts`](chat_model.ts): retry, cooldown and JSON over one vendor call.
4. [`llm_calls.ts`](llm_calls.ts): budgets and the concurrency pool.
