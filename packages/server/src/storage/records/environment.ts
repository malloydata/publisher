// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

/**
 * What a published version does when an edit of a BigQuery connection leads a table
 * name that it uses to another project: refuse its sources, or follow the name there.
 */
export type TableMoves = "refuse" | "follow";

export interface EnvironmentRecord {
   id: string;
   name: string;
   path: string;
   description?: string;
   /** `refuse` where the row says nothing, or nothing that can be read. */
   tableMoves: TableMoves;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}
