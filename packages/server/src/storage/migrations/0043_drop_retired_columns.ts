// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.32.0 (#2851): columns that no release from 0.29.0 on reads are dropped:
// `packages.metadata` (NULL since 0024), `packages.manifest_path` (always
// `''`) and `version_contracts.contracts_malloy`. 0.31.3 accepts a store
// without them (its RETIRED_COLUMNS). DuckDB drops no column of a table that
// has an index, so the index is made again after.

import type { Migration } from "./migration";

export const dropRetiredColumns: Migration = {
   id: 43,
   name: "drop_retired_columns",
   compatibleWithPrior: true,
   statements: [
      "DROP INDEX IF EXISTS idx_packages_environment_id",
      "ALTER TABLE packages DROP COLUMN IF EXISTS metadata",
      "ALTER TABLE packages DROP COLUMN IF EXISTS manifest_path",
      "CREATE INDEX IF NOT EXISTS idx_packages_environment_id ON packages(environment_id)",
      "ALTER TABLE version_contracts DROP COLUMN IF EXISTS contracts_malloy",
   ],
};
