// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.29.0 (#2850): index builds stop writing `catalog_nodes`, `catalog_edges`
// and `dimension_values`, a copy of each package's catalog and of its indexed
// values that nothing read back. The rows are emptied rather than left to
// linger, because `dimension_values` holds warehouse values. A package or
// environment delete still deletes from them while they exist, for the rows a
// server rolled back to 0.28.x writes again (catalog_store.ts). The tables stay:
// every 0.28.x shape check refuses a store that lacks them, and 0.28.x writes
// them on its next index build after a rollback. This release's shape check
// accepts their absence (RETIRED_TABLES, storage/duckdb/schema_shape.ts), so
// 0.31.0 can drop them and this release still opens the store.

import { tableExists } from "./introspect";
import type { Migration } from "./migration";

export const emptyRetrievalCopies: Migration = {
   id: 35,
   name: "empty_retrieval_copies",
   compatibleWithPrior: true,
   // Each DELETE is issued by `run`, guarded.
   statements: [],
   // A table already dropped by hand is skipped: the shape check accepts its
   // absence, so the boot goes on rather than failing on a raw SQL error.
   run: async (tx) => {
      for (const table of [
         "catalog_nodes",
         "catalog_edges",
         "dimension_values",
      ]) {
         if (await tableExists(tx, table)) {
            await tx.run(`DELETE FROM ${table}`);
         }
      }
   },
};
