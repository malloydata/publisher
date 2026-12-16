// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DEFAULT_EMBEDDING_MIN_SIMILARITY } from "../../constants";
import {
   EMBEDDING_PROVIDER_NAMES,
   PROVIDER_NAMES,
} from "../../retrieval/llm/provider_names";
import {
   DEFAULT_LLM_CONCURRENCY,
   DEFAULT_LLM_MAX_CALLS_PER_REQUEST,
   DEFAULT_LLM_MAX_CALLS_PER_SYNC,
   DEFAULT_LLM_TIMEOUT_MS,
   DIMENSION_VALUE_DEFAULTS,
   EMBEDDING_BATCH_TIMEOUT_MS,
} from "../../retrieval/defaults";
import { setting } from "../setting";
import { boolean, integer, number, oneOf, string, structured } from "../types";

/**
 * The configuration design's `retrieval` table: the block itself, and every
 * scalar leaf of it. config.ts assembles the block from the leaves' flags,
 * variables and file keys and retrieval/config.ts validates it as one object,
 * since `provider` decides which other fields apply. So a leaf has no default
 * here where the block's validation supplies one (an `llm` block needs a
 * provider before its limits mean anything); its `defaultText` says what it is.
 */
export const retrieval = [
   setting({
      key: "retrieval",
      type: structured(),
      kind: "structured",
      description:
         "Semantic retrieval: indexing limits, the LLM, the embedding provider and value search.",
      aliases: { file: ["retrieval"] },
   }),
   setting({
      key: "retrieval.llm.provider",
      type: oneOf(PROVIDER_NAMES),
      description:
         "Chat model provider for index-time keyphrases and source summaries; unset turns every LLM feature off.",
      notes: 'Which provider serves the chat model behind index-time keyphrases and source summaries. Unset: every LLM feature is off. It decides which other `retrieval.llm` fields apply: `openai-compatible` needs `baseUrl`, `vertex` needs `projectId` and `location`, and every keyed provider needs `retrieval.llm.apiKey`. The block is assembled from every source and then checked as one, so a variable that changes the provider is checked against the file\'s other fields. See "Providers and the retrieval settings" below.',
      defaultText: "_unset_ (LLM features off)",
      aliases: { file: ["retrieval.llm.provider"] },
   }),
   setting({
      key: "retrieval.llm.model",
      type: string(),
      description: "Chat model name; required with a provider.",
      aliases: { file: ["retrieval.llm.model"] },
   }),
   setting({
      key: "retrieval.llm.baseUrl",
      type: string(),
      description:
         "Base URL of the chat API; required for openai-compatible, else the provider's.",
      defaultText: "the provider's",
      aliases: { file: ["retrieval.llm.baseUrl"] },
   }),
   setting({
      key: "retrieval.llm.projectId",
      type: string(),
      description: "Google Cloud project of a vertex chat model.",
      aliases: { file: ["retrieval.llm.projectId"] },
   }),
   setting({
      key: "retrieval.llm.location",
      type: string(),
      description: "Google Cloud region of a vertex chat model.",
      aliases: { file: ["retrieval.llm.location"] },
   }),
   setting({
      key: "retrieval.llm.timeoutMs",
      type: integer({ min: 1 }),
      description:
         "Milliseconds one chat call may take. A get_context judge attempt gets a fifth of it, at least 6 s and at most this.",
      defaultText: `\`${DEFAULT_LLM_TIMEOUT_MS}\` with a provider`,
      aliases: { file: ["retrieval.llm.timeoutMs"] },
   }),
   setting({
      key: "retrieval.llm.concurrency",
      type: integer({ min: 1 }),
      description:
         "Chat calls in flight at once, counted per `get_context` call and per index build: two running together each get this many.",
      defaultText: `\`${DEFAULT_LLM_CONCURRENCY}\` with a provider`,
      aliases: { file: ["retrieval.llm.concurrency"] },
   }),
   setting({
      key: "retrieval.llm.maxCallsPerSync",
      type: integer({ min: 1 }),
      description:
         "Most chat calls one index build may make; the spend ceiling.",
      defaultText: `\`${DEFAULT_LLM_MAX_CALLS_PER_SYNC}\` with a provider`,
      aliases: { file: ["retrieval.llm.maxCallsPerSync"] },
   }),
   setting({
      key: "retrieval.llm.maxCallsPerRequest",
      type: integer({ min: 1 }),
      description:
         "Most chat requests one get_context request may send; a judge call past it is not sent, and that source is served its top search matches, unchecked.",
      defaultText: `\`${DEFAULT_LLM_MAX_CALLS_PER_REQUEST}\` with a provider`,
      aliases: { file: ["retrieval.llm.maxCallsPerRequest"] },
   }),
   setting({
      key: "retrieval.embedding.provider",
      type: oneOf(EMBEDDING_PROVIDER_NAMES),
      description:
         "Embedding provider; unset reads the OpenAI-compatible settings.",
      notes: "Which provider serves embeddings. Unset: an OpenAI-compatible endpoint, set by `retrieval.embedding.baseUrl` and the rest. It decides which other `retrieval.embedding` fields apply: every provider but `openai` needs `model`, `openai-compatible` needs `baseUrl`, and `vertex` needs `projectId` and `location`. A `google` or `vertex` provider never reads `PUBLISHER_RETRIEVAL_EMBEDDING_MODEL`, `PUBLISHER_RETRIEVAL_EMBEDDING_BASE_URL` or `PUBLISHER_RETRIEVAL_EMBEDDING_DIMENSIONS`, which were only ever the OpenAI-compatible provider's.",
      defaultText: "_unset_ (OpenAI-compatible)",
      aliases: { file: ["retrieval.embedding.provider"] },
   }),
   setting({
      key: "retrieval.embedding.projectId",
      type: string(),
      description: "Google Cloud project of a vertex embedding model.",
      aliases: { file: ["retrieval.embedding.projectId"] },
   }),
   setting({
      key: "retrieval.embedding.location",
      type: string(),
      description: "Google Cloud region of a vertex embedding model.",
      aliases: { file: ["retrieval.embedding.location"] },
   }),
   setting({
      key: "retrieval.embedding.queryPrefix",
      type: string({ trim: false }),
      description:
         "Text put before a search query, as written (spaces included).",
      defaultText: "empty",
      aliases: { file: ["retrieval.embedding.queryPrefix"] },
   }),
   setting({
      key: "retrieval.embedding.documentPrefix",
      type: string({ trim: false }),
      description:
         "Text put before indexed text, as written; a change re-embeds every package.",
      defaultText: "empty",
      aliases: { file: ["retrieval.embedding.documentPrefix"] },
   }),
   setting({
      key: "retrieval.embedding.timeoutMs",
      type: integer({ min: 1 }),
      description:
         "Milliseconds one bulk embedding request may take, in the package and connection-schema indexes; a search query's embedding keeps its 5 s limit.",
      notes: "Per-attempt deadline of one bulk embedding request of up to 256 rows, for the package index and the connection-schema index. Raise it for a slow or shared embedding server, such as a local model on CPU. The connection-schema index embeds inside the first `search_database_schema` call for a schema (and again after a schema change or a restart), without retries, so a higher value also lets that call wait longer before it ranks lexically. A search query's embedding keeps its 5 s limit.",
      // malloy-text: a number shown in the settings reference, never compiled
      defaultText: `\`${EMBEDDING_BATCH_TIMEOUT_MS}\``,
   }),
   setting({
      key: "retrieval.dimensionValues.enabled",
      type: boolean(),
      default: DIMENSION_VALUE_DEFAULTS.enabled,
      description:
         'Value search: off reads no #(index) value and answers a dimensional_value target with "No index".',
      aliases: {
         file: ["retrieval.dimensionValues.enabled"],
         // The block's parser took a JSON boolean only.
         today: { file: "json-boolean" },
      },
   }),
   setting({
      key: "retrieval.dimensionValues.givens",
      type: structured(),
      kind: "structured",
      description:
         "Local development only: per package, givens passed to every value-index read, so a source that filters on one is indexed for the listed values only.",
      notes: 'Local development only. An object of packages, each an object of givens, each one value or a list: `{ "<package>": { "REGION": ["West", "South"] } }`. Each `#(index)` dimension is read once per combination of the listed values (at most 50). A source whose model filters on a listed given is read with it, so its values come only from the matching rows; a source that does not use the given is read whole. A source gated by `column = $GIVEN`, or filtering on a given with no default, is skipped unless its given is listed here. Never published with a package, and hosted Credible never reads it. See "Narrowing the value index for local development" below.',
      defaultText: "_unset_ (gated sources skipped)",
      aliases: { file: ["retrieval.dimensionValues.givens"] },
   }),
   setting({
      key: "retrieval.embedding.apiKey",
      type: string(),
      secret: true,
      description:
         "Key of the embedding provider; unset turns semantic search off, except for providers that need none.",
      notes: 'Turns on embedding closeness in `get_context`\'s search, and embedding ranking in `search_database_schema` (see below). Sent as a bearer token to the embedding endpoint. Unset: `get_context` ranks by keyword and stored values only. Must be set explicitly; an ambient `OPENAI_API_KEY` is deliberately not read. See "How get_context searches" below.',
      aliases: { env: ["EMBEDDING_API_KEY"] },
   }),
   setting({
      key: "retrieval.embedding.model",
      type: string(),
      description: "Embedding model; text-embedding-3-small for OpenAI.",
      notes: "Embedding model name sent to the endpoint. Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.model` in `publisher.config.json`.",
      defaultText: "`text-embedding-3-small` for OpenAI",
      aliases: {
         env: ["EMBEDDING_MODEL"],
         file: ["retrieval.embedding.model"],
      },
   }),
   setting({
      key: "retrieval.embedding.baseUrl",
      type: string(),
      description:
         "Base URL of the embedding API; default the provider's, else https://api.openai.com/v1.",
      notes: "Base URL of an OpenAI-compatible embeddings API (`POST <base>/embeddings`). Point at any compatible endpoint (e.g. a local Ollama or vLLM server). Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.baseUrl` in `publisher.config.json`.",
      defaultText: "the provider's, else `https://api.openai.com/v1`",
      aliases: {
         env: ["EMBEDDING_API_BASE"],
         file: ["retrieval.embedding.baseUrl"],
      },
   }),
   setting({
      key: "retrieval.embedding.dimensions",
      type: integer({ min: 1 }),
      description:
         "dimensions request parameter; unset takes the provider's vector length.",
      notes: "Optional `dimensions` request parameter (e.g. `512` to shrink `text-embedding-3-small` vectors). When unset the parameter is omitted, which suits providers that do not support it. Precedence is the same as for every setting: a flag, then a variable, then `retrieval.embedding.dimensions` in `publisher.config.json`.",
      aliases: {
         env: ["EMBEDDING_DIMENSIONS"],
         file: ["retrieval.embedding.dimensions"],
      },
   }),
   setting({
      key: "retrieval.embedding.minSimilarity",
      type: number({ min: 0, below: 1 }),
      default: DEFAULT_EMBEDDING_MIN_SIMILARITY,
      description:
         "Cosine-similarity floor a table must clear to be returned by search_database_schema.",
      notes: "Cosine-similarity floor a table must clear to be returned by `search_database_schema`. `get_context` has no floor. Tunable because cosine similarity is not calibrated across embedding models, so the right floor belongs to the endpoint you point at, not to Publisher. Must be in `[0, 1)`; `0` disables the floor, and an out-of-range or non-numeric value is a startup error rather than a silent clamp.",
      aliases: { env: ["EMBEDDING_MIN_SIMILARITY"] },
   }),
   setting({
      key: "retrieval.embedding.connectionSchemaIndexingEnabled",
      type: boolean(),
      default: false,
      description:
         "Let search_database_schema send a connection's table and column names to the embedding provider.",
      notes: "Allows `search_database_schema` to send a connection's schema name, table names, column names and column types, plus the agent's search text, to the embedding endpoint for semantic ranking. Never row values. A second switch on top of `PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY`, which alone covers only your own model text; unset, schema search still works and ranks lexically. Accepts `1`/`true`/`yes`/`on` and `0`/`false`/`no`/`off`. It is read when the tool is called, not at startup, so an unrecognised value does not stop the server: the tool logs a warning and ranks lexically for that call. See \"Semantic ranking for search_database_schema\" below.",
      aliases: { env: ["EMBEDDING_INDEX_CONNECTION_SCHEMA"] },
   }),
   setting({
      key: "retrieval.embedding.credentialFile",
      type: string(),
      description:
         "JSON file holding the embedding key, base URL and extra headers, read again whenever it changes.",
      notes: 'Path to a JSON file that holds the embedding provider\'s credential, for a key that arrives after startup or rotates (a mounted secret, say). Publisher checks the file\'s modification time, size and inode at each embedding call and reads it again when one changed, so a file replaced by an atomic rename is always seen. Its `apiKey` wins over `retrieval.embedding.apiKey`, its `baseUrl` over `retrieval.embedding.baseUrl`, and its `headers` are sent on every embedding request. `"apiKey": null` with a `reason` means no key for now. Not read for a `vertex` provider. Unset: the key comes from `retrieval.embedding.apiKey` as before. See "Credentials from a file" below.',
      defaultText: "_unset_",
   }),
   setting({
      key: "retrieval.llm.credentialFile",
      type: string(),
      description:
         "JSON file holding the retrieval LLM's key, base URL and extra headers, read again whenever it changes.",
      notes: 'Path to a JSON file that holds the retrieval LLM\'s credential, in the same format as `retrieval.embedding.credentialFile` (both may name one file). Its modification time, size and inode are checked at each chat call, and it is read again when one changed. Its `apiKey` wins over `retrieval.llm.apiKey`, its `baseUrl` over `retrieval.llm.baseUrl`, and its `headers` are sent on every chat request. Needs `retrieval.llm.provider`. Not read for a `vertex` provider. Unset: the key comes from `retrieval.llm.apiKey` as before. See "Credentials from a file" below.',
      defaultText: "_unset_",
   }),
   setting({
      key: "retrieval.llm.apiKey",
      type: string(),
      secret: true,
      description:
         "Key of the retrieval LLM; unset turns every LLM feature off, except for providers that need none.",
      notes: 'API key for the chat model named by `retrieval.llm` in `publisher.config.json` (OpenAI, an OpenAI-compatible server, Anthropic or Google; not needed for `ollama` or `vertex`). Used for index-time keyphrases and source summaries. Unset with a keyed provider: every LLM feature is off and nothing errors. In `publisher.config.json` only as one `${VAR}` reference; never logged. See "Providers and the retrieval settings" below.',
      aliases: { env: ["LLM_API_KEY"] },
   }),
];
