// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

export interface ConnectionRecord {
   id: string;
   environmentId: string;
   name: string;
   type: "bigquery" | "postgres" | "duckdb" | "mysql" | "snowflake" | "trino";
   config: Record<string, unknown>;
   createdAt: Date;
   updatedAt: Date;
   /** Each update adds 1; v1's ETag, and the If-Match a write names. */
   revision: number;
}
