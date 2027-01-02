// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.33.0 (#3553): the search index's vectors, value reads and summaries move
// to a store of their own (storage/derived_store.ts), under keys made of what
// each row was made from. The rows here are emptied, not copied: an old vector
// does not say which address made it, and an old value read is found by its
// version's folder. They are not left to linger, because two of the tables
// hold values read from databases. The tables stay: 0.32.x reads and writes
// them after a rollback, and builds its index again there. This does not run a
// second time, so what such a stay left goes at each start
// (deleteUnnamedRetrievalRows in storage/duckdb/schema.ts). `doc_parts` and
// `node_questions` are still in use and are left alone.

import { tableExists } from "./introspect";
import type { Migration } from "./migration";

export const emptyRetrievalTables: Migration = {
   id: 47,
   name: "empty_retrieval_tables",
   compatibleWithPrior: true,
   // Each DELETE is issued by `run`, guarded.
   statements: [],
   run: async (tx) => {
      for (const table of [
         "catalog_embeddings",
         "value_embeddings",
         "dimension_value_reads",
         "source_summaries",
      ]) {
         if (await tableExists(tx, table)) {
            await tx.run(`DELETE FROM ${table}`);
         }
      }
   },
};
