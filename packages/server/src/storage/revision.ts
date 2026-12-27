// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tables whose rows carry a `revision` (docs/publisher-v1.md, "Step 3":
 * "`revision` on every mutable record, for v1's `ETag`/`If-Match`"). Each
 * update of a row adds 1; a write that names the revision it read is applied
 * only while the row still has it.
 */
export const REVISIONED_TABLES: ReadonlySet<string> = new Set([
   "environments",
   "packages",
   "connections",
   "storage_destinations",
   "versions",
   "materializations",
]);

/**
 * A revision as stored: a row an older release inserted has none (NULL),
 * which reads as 1, the revision a row starts at.
 */
export function revisionOf(row: { revision?: unknown }): number {
   return row.revision === null || row.revision === undefined
      ? 1
      : Number(row.revision);
}

/** An update named a revision the row no longer has: someone else wrote it first. */
export class RevisionConflictError extends Error {
   readonly code = "REVISION_CONFLICT";
   constructor(
      readonly table: string,
      readonly id: string,
      readonly expected: number,
   ) {
      super(
         `REVISION_CONFLICT: ${table} row ${id} is no longer at revision ${expected}; read it again and retry`,
      );
      this.name = "RevisionConflictError";
   }
}

/** The options an update of a revisioned row takes. */
export interface RevisionedWrite {
   /** Apply only while the row is at this revision. */
   expectedRevision?: number;
}
