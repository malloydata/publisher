// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

/**
 * A warehouse materialization builds write to and materialized queries are
 * served from. Stored apart from `ConnectionRecord` because it is not one: it is
 * never resolvable by name from a model, and its name lives in its own namespace
 * (so a row here and a connection row may share a name and mean two different
 * warehouses). `type` is a plain string rather than a union because the set of
 * warehouses a destination may be is enforced where destinations are validated,
 * not by the store.
 */
export interface StorageDestination {
   id: string;
   environmentId: string;
   name: string;
   type: string;
   config: Record<string, unknown>;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}
