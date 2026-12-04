// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.239 (#977): the incremental ledger, the durable `covered_through`
// boundary of each incrementally refreshed source, keyed here on
// (environment, package, source). Re-keyed onto the table in 0009 and onto
// the table and its destination in 0010.

import type { Migration } from "./migration";

export const incrementalLedger: Migration = {
   id: 8,
   name: "incremental_ledger",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS incremental_ledger (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         source_entity_id VARCHAR NOT NULL,
         covered_through_value VARCHAR NOT NULL,
         covered_through_type VARCHAR NOT NULL,
         watermark_dimension VARCHAR NOT NULL,
         merge_key_dimensions JSON NOT NULL,
         derived_strategy VARCHAR NOT NULL,
         physical_table_name VARCHAR NOT NULL,
         connection_name VARCHAR NOT NULL,
         advanced_by_materialization_id VARCHAR,
         advanced_at TIMESTAMP NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_id, package_name, source_entity_id)
      )
      `,
      // Load-bearing: package_name is not a key prefix, so deleting a package's
      // rows would otherwise scan the table.
      "CREATE INDEX IF NOT EXISTS idx_incremental_ledger_environment_package ON incremental_ledger(environment_id, package_name)",
   ],
};
