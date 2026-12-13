// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.240 (#983): the incremental ledger is keyed on the physical table, not
// the package. A host serving several versions of one package uses
// version-qualified package names, so a package key gave a shared table a
// fresh row, and a full re-seed over the live table, after every publish.
//
// DuckDB cannot re-key a table in place. Dropping is safe for this table only:
// the ledger caches a boundary whose miss path is a seed, so losing it costs
// one full rebuild per incremental source.

import { logger } from "../../logger";
import { hasRows, primaryKey } from "./introspect";
import type { Migration } from "./migration";

export const incrementalLedgerByTable: Migration = {
   id: 9,
   name: "incremental_ledger_by_table",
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
         PRIMARY KEY (environment_id, connection_name, physical_table_name)
      )
      `,
      "CREATE INDEX IF NOT EXISTS idx_incremental_ledger_environment_package ON incremental_ledger(environment_id, package_name)",
   ],
   run: async (tx, applyStatements) => {
      const key = await primaryKey(tx, "incremental_ledger");
      if (key.includes("package_name")) {
         if (await hasRows(tx, "incremental_ledger")) {
            logger.info(
               "Re-keying the incremental ledger onto (environment, connection, table); recorded covered_through boundaries are discarded, so each incremental source rebuilds in full once and then resumes advancing by delta",
            );
         }
         await tx.run("DROP TABLE incremental_ledger");
      }
      await applyStatements();
   },
};
