// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.28.3 (#2844): three tables no release reads or writes any more are
// emptied, the first half of dropping them. `entity_embeddings` and
// `entity_keyphrases` were the retrieval index before 0.12.0 rebuilt it on
// the catalog tables (0014) and source summaries (0012); `incremental_ledger`
// was the per-process incremental boundary until 0.27.0 read it from the
// committed manifest. The two embedding tables were cleared only on a package
// or environment delete, and `incremental_ledger` not at all since 0.27.0, so
// a deleted package's rows could linger; emptying them lets the purge stop
// deleting from them. They stay in place because every earlier release's
// shape check refuses a store that lacks them; this release's shape check
// accepts their absence (RETIRED_TABLES, storage/duckdb/schema_shape.ts), so
// a later release can drop them and still be rolled back to this one. 0.28.x
// only deletes from them, so it opens the store as it is.

import { tableExists } from "./introspect";
import type { Migration } from "./migration";

export const emptyRetiredTables: Migration = {
   id: 33,
   name: "empty_retired_tables",
   compatibleWithPrior: true,
   // Each DELETE is issued by `run`, guarded.
   statements: [],
   // A table already dropped by hand is skipped: the shape check accepts its
   // absence, so the boot goes on rather than failing on a raw SQL error.
   run: async (tx) => {
      for (const table of [
         "entity_embeddings",
         "entity_keyphrases",
         "incremental_ledger",
      ]) {
         if (await tableExists(tx, table)) {
            await tx.run(`DELETE FROM ${table}`);
         }
      }
   },
};
