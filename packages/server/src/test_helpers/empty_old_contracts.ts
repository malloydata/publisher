// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { contractRowGuard } from "../service/address/contract_row_guard";
import type { CatalogQueries } from "../storage/catalog_driver";
import {
   keysWithOldText,
   moveOldContract,
} from "../storage/duckdb/VersionContractRepository";

/**
 * Empty the old column `version_contracts.contract`: the step that the
 * migration that drops it takes first, in its transaction. No release runs it
 * yet, so it is here, held by old_contract_column.spec.ts, until that migration
 * takes it over.
 *
 * A row's guard (`written_for`) is worked out over the old text too, so without
 * this a contract that is not whole no longer counts once the column is gone,
 * and its version is captured again. Migrations run before `moveOldContracts`,
 * so a store that comes straight from 0.32.x has rows that no open has moved:
 * they are moved here.
 */
export async function emptyOldContracts(tx: CatalogQueries): Promise<void> {
   for (const key of await keysWithOldText(tx)) {
      await moveOldContract(tx, key);
      const row = (await tx.get<{
         content_hash: string | null;
         contract_location: string | null;
      }>(
         "SELECT content_hash, contract_location FROM version_contracts WHERE environment_id = ? AND package_name = ? AND version_id = ?",
         [...key],
      ))!;
      await tx.run(
         "UPDATE version_contracts SET contract = NULL, written_for = ? WHERE environment_id = ? AND package_name = ? AND version_id = ?",
         [
            contractRowGuard({
               contentHash: row.content_hash,
               contract: null,
               contractLocation: row.contract_location,
            }),
            ...key,
         ],
      );
   }
}
