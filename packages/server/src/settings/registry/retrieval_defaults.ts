// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `retrieval` block's defaults, in a module that imports
 * nothing, so the settings registry can name them without importing the
 * retrieval code (see import_cycles.spec.ts). ./config.ts re-exports them.
 */

export const DEFAULT_LLM_TIMEOUT_MS = 30_000;

/**
 * Default of `retrieval.embedding.timeoutMs`, the deadline of one bulk
 * (index-build) embedding request; read the value in force through
 * `embeddingBatchTimeoutMs()`.
 */
export const EMBEDDING_BATCH_TIMEOUT_MS = 30_000;
export const DEFAULT_LLM_CONCURRENCY = 4;
export const DEFAULT_LLM_MAX_CALLS_PER_SYNC = 300;
export const DEFAULT_LLM_MAX_CALLS_PER_REQUEST = 20;

/** What each `retrieval.dimensionValues` key means when the operator leaves it out. */
export const DIMENSION_VALUE_DEFAULTS = { enabled: true, givens: {} } as const;
