// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.32.0 (#2851, #2852): `versions.git_commit_sha` (always NULL) and
// `versions.host_owned` (`versions.owner` says it) are dropped, and the
// indexes that 0044 dropped are made again as 0013 and 0026 made them. 0.31.3
// accepts a store without the columns (its RETIRED_COLUMNS); every release
// before it declares `host_owned` and refuses the store with
// PUBLISHER_STORE_SCHEMA_MISMATCH, so 0.31.3 is the oldest to roll back to.

import type { Migration } from "./migration";

export const dropVersionsColumns: Migration = {
   id: 45,
   name: "drop_versions_columns",
   compatibleWithPrior: true,
   statements: [
      "ALTER TABLE versions DROP COLUMN IF EXISTS git_commit_sha",
      "ALTER TABLE versions DROP COLUMN IF EXISTS host_owned",
      "CREATE INDEX IF NOT EXISTS idx_versions_environment_package ON versions(environment_id, package_name)",
      "CREATE UNIQUE INDEX IF NOT EXISTS idx_versions_package_seq ON versions (environment_id, package_name, seq)",
   ],
};
