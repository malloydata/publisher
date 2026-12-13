// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// One seq per package's version (docs/publisher-v1.md, the versions table's
// UNIQUE (environment, package, seq)), as an index: DuckDB cannot add a
// constraint to a table that has rows, nor create an index in the transaction
// that backfilled the column (0025). It allows the NULL seq of a row the
// release before inserts.

import type { Migration } from "./migration";

export const versionSeqUnique: Migration = {
   id: 26,
   name: "version_seq_unique",
   compatibleWithPrior: true,
   statements: [
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_versions_package_seq ON versions (environment_id, package_name, seq)",
   ],
};
