// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A staged read refused by its origin's configuration (a build session that
 * is not in UTC): every attempt meets the same configuration, so no retry
 * builds it. The staged build reports it as a refusal, never retryable.
 */
export class StagedOriginRefusedError extends Error {}
