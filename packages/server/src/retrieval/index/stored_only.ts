// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build from stored rows alone, which a load makes before its package
 * serves (engine_state.ts indexFromStored). It asks no provider and no
 * database, and since the package may never serve, it deletes nothing: what
 * a whole build would delete waits in {@link StoredOnly.deletes}.
 */
export interface StoredOnly {
   /** Run once the package serves. */
   deletes: (() => Promise<unknown>)[];
}

/** A row the index needs is not stored, so the index has to be built. */
export class NotStoredError extends Error {
   constructor(what: string) {
      super(`not stored: ${what}`);
      this.name = "NotStoredError";
   }
}
