// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How this release notices that a release before 0.31.0 has opened the store
 * since this one last did. Such a release ignores the tables and columns
 * migration 0041 added, and a restart of it can bind a manifest, or load a
 * contract, that was rewritten in place, without writing any row. So what this
 * release stored about either can be out of date while every column still
 * matches.
 *
 * The mark is a row in `syncs` of an environment that does not exist. The
 * cleanup at open of the releases before 0.31.0 (the first statement of
 * `sweepOrphanSecrets`) deletes it. If it is gone, one of them has opened this
 * store since, and may have bound other tables or read another contract.
 *
 * This release's own cleanup leaves the mark out, and every later one must.
 * That exception must never go into a 0.30.x patch, and every 0.30.x patch
 * must keep the statement: without it the mark says nothing.
 *
 * Two gaps are accepted. When 0.30.x's delete fails, it logs a warning and
 * starts anyway, and the mark stays. When a 0.30.x server on Postgres loses
 * the store's lock, and takes it back after this release opened and stopped in
 * between, it does not open the store again, and the mark stays. In both, only
 * the columns guard a row (`content_hash` and `manifest_path` of a binding,
 * `written_for` of a contract), so keep comparing them.
 */

import type { CatalogDriver } from "./catalog_driver";
import { tableExists } from "./migrations/introspect";

/** No environment has this id: those are made by `newId` or are random UUIDs. */
export const STORE_MARK_ENVIRONMENT = "publisher:store-mark-0310";
const STORE_MARK_NAME = "mark";

/**
 * With the mark missing, clear what an older release can have made stale, and
 * set the mark, in one transaction. Run at each open, after the migrations and
 * before anything reads the store. A failure fails the open: passed over,
 * stale rows would be taken for current ones.
 *
 * With the records on Postgres, the local `publisher.db` gets a mark too,
 * since it is migrated the same way. Nothing reads its records, so it does no
 * harm.
 */
export async function clearStaleAfterOlderRelease(
   db: CatalogDriver,
): Promise<void> {
   await db.transaction(async (tx) => {
      // Only a later release drops `syncs`, and none before 0.31.0 opens a store without it.
      if (!(await tableExists(tx, "syncs"))) return;
      const mark = await tx.get(
         "SELECT name FROM syncs WHERE environment_id = ? AND name = ?",
         [STORE_MARK_ENVIRONMENT, STORE_MARK_NAME],
      );
      if (mark) return;
      await tx.run("DELETE FROM version_bindings");
      // The file at a contract's location may be another one now. The row then
      // counts as the older release's: none of the added columns is read, nor
      // is `contract_hash` used to check the file read next. A captured
      // contract is in the row itself, and its guard notices a change.
      await tx.run(
         "UPDATE version_contracts SET written_for = NULL WHERE contract_location IS NOT NULL",
      );
      const now = new Date().toISOString();
      await tx.run(
         `INSERT INTO syncs
             (environment_id, name, source, package_name, settings, secret_ref, created_at, updated_at)
          VALUES (?, ?, '', '', '{}', NULL, ?, ?)`,
         [STORE_MARK_ENVIRONMENT, STORE_MARK_NAME, now, now],
      );
   });
}
