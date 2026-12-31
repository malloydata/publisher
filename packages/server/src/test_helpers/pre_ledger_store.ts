// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver } from "../storage/catalog_driver";
import { LEDGER_TABLE } from "../storage/migrations/runner";

/**
 * Make a store `initializeSchema` built look like one a release before the
 * migration ledger left: such a release kept no `schema_migrations`, so the
 * next boot runs every migration over whatever the store holds. Specs that
 * seed an older shape on top of today's schema call this, or the runner would
 * read the ledger, see every migration applied, and skip the one under test.
 * Such a store still has the columns 0043 and 0045 drop, which the migrations
 * before those read, so they are put back first, empty.
 */
export async function forgetMigrationLedger(
   db: Pick<CatalogDriver, "run">,
): Promise<void> {
   await restoreDroppedColumns(db);
   await db.run(`DROP TABLE IF EXISTS ${LEDGER_TABLE}`);
}

/** Put back, empty, the columns that 0043 and 0045 drop. */
export async function restoreDroppedColumns(
   db: Pick<CatalogDriver, "run">,
): Promise<void> {
   for (const column of [
      "packages ADD COLUMN IF NOT EXISTS metadata JSON",
      "packages ADD COLUMN IF NOT EXISTS manifest_path VARCHAR",
      "version_contracts ADD COLUMN IF NOT EXISTS contracts_malloy VARCHAR",
      "versions ADD COLUMN IF NOT EXISTS git_commit_sha VARCHAR",
      "versions ADD COLUMN IF NOT EXISTS host_owned BOOLEAN",
   ]) {
      await db.run(`ALTER TABLE ${column}`);
   }
}
