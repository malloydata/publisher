// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The server's locks and their ranks (docs/design/server-domain.md §2.1).
 * Rank follows depth in the aggregate tree: a lock is only ever taken while
 * every lock its context holds has a lower rank, and peers of one rank are
 * taken in identity order (their keys, compared as strings). Each lock is a
 * field of the object it protects; a registry's lock guards the creates and
 * deletes of its children (SD-Q14). The Postgres advisory locks
 * (`adminSchema` 68, `adminTable` 70) are not in-process mutexes and are not
 * listed. The admission slots are unranked ({@link BoundedSemaphore}).
 */
export const LOCK_RANKS = {
   /** The server's environment registry: an environment's create and delete. */
   server: 5,
   /** SD-L0: one environment's load, reload, create, PATCH and delete. */
   environment: 10,
   /** SD-L1: an environment's connection set. */
   connections: 20,
   /** An environment's package registry: a package's create and delete. */
   packages: 25,
   /** SD-L2: a package's directory, unversioned copy, versions and `latest`. */
   package: 30,
   /** SD-L3: one version's slot. */
   versionSlot: 40,
   /** SD-L3′: one version's folder. */
   versionSlotFiles: 45,
   /**
    * A package's placement (#2345): a new version's folder placement, and a
    * package delete from its move aside through its rows' delete. Taken
    * inside a version's locks; only the store's connection is taken under it.
    */
   packagePlacement: 47,
   /** A sync's dlt child: held across the child and the handling of its events, which take `tableSet` and below. */
   dltChild: 48,
   /** The dlt work directory's removals: a retry of a failed cleanup, and a run's own. */
   dltWorkDir: 49,
   /** SD-L4: a package's table claims and run metadata. */
   tableSet: 50,
   /** SD-L5: builds at one author-chosen table name, by `leafKey`. */
   tableName: 60,
   /** SD-L8: the theme store's cache and rows. */
   themeStore: 85,
   /**
    * SD-L9: one DuckDB instance's exclusive steps (a lockdown, a DuckLake
    * attach, a memory release); reentrant by context. Its steps run
    * statements, so it is taken before their `statementGate`.
    */
   duckdbInstance: 93,
   /**
    * One DuckDB instance's connection setups, when Malloy locks the instance
    * (duckdb_instance_sharing.ts). Any statement may wait for its connection's
    * setup, so it is taken after `duckdbInstance`; a setup runs statements,
    * so before `statementGate`.
    */
   duckdbSetup: 94,
   /** SD-L6: the store's own connection (DuckDB's or Postgres'); a leaf. */
   storeConn: 95,
   /** SD-L7: a DuckDB connection's statements; a leaf, reentrant by context. */
   statementGate: 96,
} as const;

/** The name of a ranked lock. */
export type LockKind = keyof typeof LOCK_RANKS;
