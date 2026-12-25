// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

/** A dlt source, its settings and its write-only secrets, in the environment that holds it. */
export interface SyncRecord {
   environmentId: string;
   name: string;
   source: string;
   /** The package that owns the sync. */
   package: string;
   settings: Record<string, unknown>;
   secrets: Record<string, string>;
   /**
    * The stored secret could not be decrypted with the keys set, so
    * `secrets` is empty: kept as stored by a write that sends none.
    */
   secretsUnreadable?: true;
   createdAt: Date;
   updatedAt: Date;
   /** Each write that changes the row adds 1; a sync is keyed by name, so no write names it. */
   revision: number;
}

export type SyncInput = Pick<
   SyncRecord,
   "name" | "source" | "package" | "settings" | "secrets"
>;
