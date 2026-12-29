// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.32.0 (#2844, #2850): six tables that no release from 0.29.0 on reads or
// writes, emptied by 0033 and 0035, are dropped. 0.31.3 accepts a store
// without them (its RETIRED_TABLES), so it still opens this one.

import type { Migration } from "./migration";

export const dropRetiredTables: Migration = {
   id: 42,
   name: "drop_retired_tables",
   compatibleWithPrior: true,
   statements: [
      "DROP TABLE IF EXISTS entity_embeddings",
      "DROP TABLE IF EXISTS entity_keyphrases",
      "DROP TABLE IF EXISTS incremental_ledger",
      "DROP TABLE IF EXISTS catalog_nodes",
      "DROP TABLE IF EXISTS catalog_edges",
      "DROP TABLE IF EXISTS dimension_values",
   ],
};
