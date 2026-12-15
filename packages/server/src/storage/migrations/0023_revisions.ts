// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, "Step 3": a `revision` on every mutable record, for
// v1's ETag and If-Match. Each update of a row adds 1. Nullable with a default
// because DuckDB cannot add a NOT NULL column to a table that has rows; a NULL
// (a row the release before inserts after a rollback) reads as 1. A new
// column, which the release before never reads.

import type { Migration } from "./migration";

const TABLES = [
   "environments",
   "packages",
   "connections",
   "storage_destinations",
   "versions",
   "materializations",
];

export const revisions: Migration = {
   id: 23,
   name: "revisions",
   compatibleWithPrior: true,
   statements: TABLES.flatMap((table) => [
      `ALTER TABLE ${table} ADD COLUMN IF NOT EXISTS revision BIGINT DEFAULT 1`,
      `UPDATE ${table} SET revision = 1 WHERE revision IS NULL`,
   ]),
};
