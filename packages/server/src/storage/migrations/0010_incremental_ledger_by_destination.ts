// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.250 (#1053): the storage destination joins the incremental ledger's key.
// A destination and a connection are separate namespaces that may share a
// name, and a source's physical name does not change when it moves between
// them, so without it a boundary measured on a stored table is
// indistinguishable from one measured on a database table of the same name.
// '' rather than NULL for "the connection's own warehouse", so the key stays a
// plain equality (a NULL in the key defeats ON CONFLICT).
//
// Dropped and recreated, as in 0009, with the same cost.

import { logger } from "../../logger";
import { hasRows, primaryKey } from "./introspect";
import type { Migration } from "./migration";

export const incrementalLedgerByDestination: Migration = {
   id: 10,
   name: "incremental_ledger_by_destination",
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
         storage_destination_name VARCHAR NOT NULL DEFAULT '',
         advanced_by_materialization_id VARCHAR,
         advanced_at TIMESTAMP NOT NULL,
         created_at TIMESTAMP NOT NULL,
         PRIMARY KEY (
         environment_id, connection_name, storage_destination_name,
         physical_table_name)
      )
      `,
      "CREATE INDEX IF NOT EXISTS idx_incremental_ledger_environment_package ON incremental_ledger(environment_id, package_name)",
   ],
   run: async (tx, applyStatements) => {
      const key = await primaryKey(tx, "incremental_ledger");
      if (key.length > 0 && !key.includes("storage_destination_name")) {
         if (await hasRows(tx, "incremental_ledger")) {
            logger.info(
               "Re-keying the incremental ledger onto (environment, connection, store, table); recorded covered_through boundaries are discarded, so each incremental source rebuilds in full once and then resumes advancing by delta",
            );
         }
         await tx.run("DROP TABLE incremental_ledger");
      }
      await applyStatements();
   },
};
