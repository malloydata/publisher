// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { LEDGER_TABLE } from "../storage/migrations/runner";

/**
 * Make a store `initializeSchema` built look like one a release before the
 * migration ledger left: such a release kept no `schema_migrations`, so the
 * next boot runs every migration over whatever the store holds. Specs that
 * seed an older shape on top of today's schema call this, or the runner would
 * read the ledger, see every migration applied, and skip the one under test.
 */
export async function forgetMigrationLedger(
   db: DuckDBConnection,
): Promise<void> {
   await db.run(`DROP TABLE IF EXISTS ${LEDGER_TABLE}`);
}
