// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.32.0 (#2852): both indexes of `versions` are dropped, so that 0045 can
// drop two columns and make the indexes again. DuckDB refuses the column drop
// in the transaction that drops these indexes, so this commits first. Between
// the two the store has no index on `versions`: a server stopped there makes
// them at its next start, and 0.31.3, which checks no index, opens it.

import type { Migration } from "./migration";

export const dropVersionsIndexes: Migration = {
   id: 44,
   name: "drop_versions_indexes",
   compatibleWithPrior: true,
   statements: [
      "DROP INDEX IF EXISTS idx_versions_environment_package",
      "DROP INDEX IF EXISTS idx_versions_package_seq",
   ],
};
