// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The server's locks and their ranks (docs/design/server-domain.md §2.1).
 * Rank follows depth in the aggregate tree: a lock is only ever taken while
 * every lock its context holds has a lower rank, and peers of one rank are
 * taken in identity order (their keys, compared as strings). `server` (5) and
 * the Postgres advisory locks (`adminSchema` 68, `adminTable` 70) are not
 * in-process mutexes and are not listed. The admission slots are unranked
 * ({@link BoundedSemaphore}).
 */
export const LOCK_RANKS = {
   /** SD-L0: an environment's load, reload, create, PATCH and delete. */
   environment: 10,
   /** SD-L1: an environment's connection set. */
   connections: 20,
   /** SD-L2: a package's directory, unversioned copy, versions and `latest`. */
   package: 30,
   /** SD-L3: one version (the future `versionSlot`). */
   versionSlot: 40,
   /** SD-L3′: one version's folder (kept as `versionSlotFiles`). */
   versionSlotFiles: 45,
   /** SD-L4: a package's table claims and run metadata. */
   tableSet: 50,
   /** SD-L5: builds at one author-chosen table name, by `leafKey`. */
   tableName: 60,
   /** SD-L8: the theme store's cache and rows. */
   themeStore: 85,
   /** SD-L6: the store's own connection (DuckDB's or Postgres'); a leaf. */
   storeConn: 95,
   /** SD-L7: a DuckDB connection's statements; a leaf, reentrant by context. */
   statementGate: 96,
} as const;

/** The name of a ranked lock. */
export type LockKind = keyof typeof LOCK_RANKS;
