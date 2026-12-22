// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Administering a `storage=` destination's tables outside a build: dropping one
 * recorded table (and its backup), listing a schema's tables, creating schemas,
 * and reclaiming a DuckLake catalog's expired snapshots and unreferenced files.
 * Each runs on an isolated, locked-down session from the build session. Read
 * by the `storage=` tier, catalog_admin.ts and the destination controller.
 *
 * Effects: SQL in the destination (drops, schema creates, catalog reads,
 * DuckLake snapshot expiry and file deletion); a read of the environment's
 * destinations directory.
 */

import { existsSync, readdirSync } from "node:fs";
import path from "node:path";
import type { components } from "../../../api";
import { BadRequestError, StorageCatalogNotFoundError } from "../../../errors";
import {
   attachDuckLakeReadOnlyIfPresent,
   attachDuckLakeReadWrite,
} from "../../connections/connection";
import { escapeSQL } from "../../duckdb/duckdb_session_setup";
import { assertAttachableCatalogName } from "../../core/reserved_catalog_names";
import {
   storageDestinationFile,
   storageDestinationRoot,
} from "../../connections/connection_config";
import { quoteIdentifier, TablePath } from "../../core/quoting";
import { refuseUnderSimulation } from "../../core/simulation";
import { STORAGE_DIALECT } from "../domain/dialect";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import { resultRows } from "./build_read_cost";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { taggedSnapshots } from "../domain/extract_snapshots";
import {
   assertSupportedDestination,
   destinationAllowlist,
   lockDownDestinationSession,
   isCatalogDestination,
   requireDuckLakeConfig,
   withDestinationSession,
   withIsolatedSession,
} from "./materialization_build_session";
import { runSQLBounded } from "../../core/bounded_sql";
import { lostCreateRace } from "./materialization_build_session";

type ApiConnection = components["schemas"]["Connection"];

/** DDL to drop a storage table by its recorded name, catalog-qualified for DuckDB. */
export function dropStorageTableSql(
   destinationName: string,
   physicalTableName: string,
   schema?: string,
): string {
   // Must name the table the way the build CREATEd it (see the CTAS sites).
   return `DROP TABLE IF EXISTS ${TablePath.renderManifest(
      storageTablePath(destinationName, physicalTableName, schema),
      STORAGE_DIALECT,
   )}`;
}

/**
 * Drop one materialized table from a `storage=` destination, on an isolated
 * read-write session (the serve attach is read-only; isolation keeps the attach
 * from colliding with another tenant's — see `createIsolatedBuildSession`).
 *
 * Exactly one named table, never a pattern or scan, so the caller decides what
 * goes: a name Publisher recorded building, or one an orchestrator assigned.
 */
export async function dropStorageTable(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   physicalTableName: string;
   environmentPath: string;
   /**
    * More tables to drop in the same session once the table is dropped (or
    * found not to be one): a table's own backup name (reclaimer.ts).
    */
   alsoDrop?: string[];
}): Promise<void> {
   // The seam the destination routes and the admin catalog API share.
   refuseUnderSimulation("dropping a storage destination table");
   const {
      destinationName,
      destinationConnection,
      physicalTableName,
      environmentPath,
   } = params;
   return withDestinationSession(
      { destinationName, destinationConnection, environmentPath },
      { purpose: "gc" },
      async (session) => {
         const schema = destinationSchemaOf(destinationConnection);
         let dropErr: unknown;
         try {
            await session.runSQL(
               dropStorageTableSql(destinationName, physicalTableName, schema),
            );
         } catch (err) {
            dropErr = err;
         }
         for (const table of params.alsoDrop ?? []) {
            await session.runSQL(
               dropStorageTableSql(destinationName, table, schema),
            );
         }
         if (dropErr !== undefined) throw dropErr;
      },
   );
}

/** Whether `catalog` holds `schema`. */
export async function schemaExists(
   session: DuckDBConnection,
   catalog: string,
   schema: string,
): Promise<boolean> {
   const found = resultRows(
      await runSQLBounded(
         session,
         `SELECT 1 FROM duckdb_schemas() WHERE database_name = '${escapeSQL(catalog)}' ` +
            `AND schema_name = '${escapeSQL(schema)}'`,
      ),
   );
   return found.length > 0;
}

/** The schemas that were absent; a create another replica won counts as made. */
export async function createSchemas(
   session: DuckDBConnection,
   catalog: string,
   schemas: readonly string[],
): Promise<string[]> {
   const created: string[] = [];
   for (const schema of schemas) {
      if (await schemaExists(session, catalog, schema)) continue;
      try {
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS ${quoteIdentifier(catalog, STORAGE_DIALECT)}.${quoteIdentifier(schema, STORAGE_DIALECT)}`,
         );
      } catch (error) {
         if (!lostCreateRace(error, "schema")) throw error;
      }
      created.push(schema);
   }
   return created;
}

/** Create each schema in a destination's catalog, never altering one that exists; answers the ones that were absent. */
export async function createStorageSchemas(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemas: readonly string[];
   environmentPath: string;
}): Promise<string[]> {
   refuseUnderSimulation("creating a schema in a storage destination");
   const { destinationName, destinationConnection, environmentPath } = params;
   return withDestinationSession(
      { destinationName, destinationConnection, environmentPath },
      { purpose: "create_schema" },
      (session) => createSchemas(session, destinationName, params.schemas),
   );
}

/**
 * The tables in one schema of a `storage=` destination, in name order.
 * Tables only: a view is never listed, so a sweep that drops what it lists
 * never reaches one.
 *
 * Read-only, on an isolated instance. A plain DuckDB destination with no
 * database file yet is reported empty rather than created by looking.
 *
 * A DuckLake destination with no catalog yet is a 404
 * ({@link StorageCatalogNotFoundError}), not empty: an empty listing invites a
 * follow-up drop or cleanup, and those attach read-write, creating the catalog.
 */
export async function listStorageTables(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   environmentPath: string;
}): Promise<string[]> {
   const {
      destinationName,
      destinationConnection,
      schemaName,
      environmentPath,
   } = params;
   assertSupportedDestination(destinationName, destinationConnection);

   return withIsolatedSession(`list_${destinationName}`, async (session) => {
      if (isCatalogDestination(destinationConnection)) {
         const cfg = requireDuckLakeConfig(
            destinationName,
            destinationConnection,
         );
         if (
            !(await attachDuckLakeReadOnlyIfPresent(
               session,
               destinationName,
               cfg,
            ))
         ) {
            throw new StorageCatalogNotFoundError(
               `Storage destination '${destinationName}' has no catalog ` +
                  `yet: nothing has been built into it.`,
            );
         }
      } else {
         // Existence is checked by listing the environment's destinations
         // directory, so the request-supplied name is only compared, never used
         // to reach the filesystem before the attach.
         const dbPath = storageDestinationFile(
            environmentPath,
            destinationName,
         );
         const destinationRoot = storageDestinationRoot(environmentPath);
         if (
            !existsSync(destinationRoot) ||
            !readdirSync(destinationRoot).includes(path.basename(dbPath))
         ) {
            return [];
         }
         assertAttachableCatalogName(destinationName);
         await session.runSQL(
            `ATTACH '${escapeSQL(dbPath)}' AS ${quoteIdentifier(destinationName, STORAGE_DIALECT)} (READ_ONLY)`,
         );
      }
      await lockDownDestinationSession(
         session,
         destinationAllowlist({ destinationConnection, environmentPath }),
      );
      const rows = resultRows(
         await runSQLBounded(
            session,
            `SELECT table_name FROM duckdb_tables() ` +
               `WHERE database_name = '${escapeSQL(destinationName)}' ` +
               `AND schema_name = '${escapeSQL(schemaName)}' ` +
               `ORDER BY table_name`,
         ),
      );
      return rows.map((row) => String(row.table_name));
   });
}

/** What on this server holds a snapshot: a loaded copy, or what a restart would bind. */
export type SnapshotHold = "stored" | "bound";

/** `fn` with the catalog's held snapshots, which stay all there are until it settles. */
export type HoldingSnapshots = <T>(
   fn: (held: ReadonlyMap<number, SnapshotHold>) => Promise<T>,
) => Promise<T>;

/** Why a snapshot an expiry was asked for, or cut off, stays. */
export interface KeptSnapshot {
   snapshotId: number;
   reason: "latest" | SnapshotHold | "not-found";
}

/** What one expiry reclaimed, and left. */
interface SnapshotExpiry {
   expiredSnapshots: number;
   expired: number[];
   kept: KeptSnapshot[];
}

/** What one storage file cleanup reclaimed. */
interface StorageFileCleanupResult extends SnapshotExpiry {
   deletedFiles: number;
}

/** A holder of a catalog's snapshots could not be read; the message names it. */
export class SnapshotHoldersUnreadableError extends Error {}

/**
 * The snapshots expiry may name: every one of `all` but the newest (the
 * catalog's head, which DuckLake keeps), and but each in `keep`. Never a
 * cut-off: an explicit list, so nothing kept is ever expired, and a
 * snapshot no one names on a shared catalog is not held back by one that
 * is.
 */
export function expirableSnapshots(
   all: readonly number[],
   keep: ReadonlySet<number>,
): number[] {
   if (all.length === 0) return [];
   // A reduce, not a spread: a catalog's snapshots outnumber the arguments
   // a call may take.
   const head = all.reduce((max, s) => (s > max ? s : max));
   return [...new Set(all)]
      .filter((s) => s !== head && !keep.has(s))
      .sort((a, b) => a - b);
}

/** The call that expires exactly `versions` of catalog `catalog`, or undefined when there are none. */
export function expireSnapshotsSql(
   catalog: string,
   versions: readonly number[],
): string | undefined {
   if (versions.length === 0) return undefined;
   for (const v of versions) {
      if (!Number.isSafeInteger(v) || v < 0) {
         throw new Error(`not a snapshot id: ${String(v)}`);
      }
   }
   return `CALL ducklake_expire_snapshots('${escapeSQL(catalog)}', versions => [${versions.join(", ")}])`;
}

/**
 * Run `fn` on a session of its own with DuckLake destination
 * `destinationName` attached read-write and the session confined to its
 * data path (and what the attach recorded), before anything there is
 * expired or deleted.
 */
async function withLockedDestination<T>(
   destinationName: string,
   destinationConnection: ApiConnection,
   purpose: string,
   fn: (session: DuckDBConnection) => Promise<T>,
): Promise<T> {
   const cfg = requireDuckLakeConfig(destinationName, destinationConnection);
   return withIsolatedSession(
      `${purpose}_${destinationName}`,
      async (session) => {
         await attachDuckLakeReadWrite(session, destinationName, cfg);
         const dataPath = cfg.storage?.bucketUrl;
         await lockDownDestinationSession(session, dataPath ? [dataPath] : []);
         return fn(session);
      },
   );
}

/**
 * The catalog's head (none for an empty answer) and, as one row (a session caps the rows a statement
 * answers), its snapshots matching `where`.
 */
async function headAndSnapshots(
   session: DuckDBConnection,
   catalog: string,
   where: string,
): Promise<{ head: number[]; listed: number[] }> {
   const [row] = resultRows(
      await runSQLBounded(
         session,
         `SELECT max(snapshot_id) AS head, list(snapshot_id::VARCHAR) FILTER (WHERE ${where}) AS l FROM ducklake_snapshots('${escapeSQL(catalog)}')`,
      ),
   );
   return {
      // No row (an empty answer) has no head.
      head:
         row?.head === null || row?.head === undefined
            ? []
            : [Number(row.head)],
      listed: (Array.isArray(row?.l) ? (row.l as unknown[]) : []).map(Number),
   };
}

/**
 * Expire `snapshots` of a DuckLake destination's catalog: the snapshots of
 * extract generations whose tables a reclaim just dropped (a drop alone
 * frees no files), but each in `keep` (one a stored or bound manifest still
 * names) and the catalog's head. Returns how many it expired.
 */
export async function expireGenerationSnapshots(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   snapshots: readonly number[];
   keep: ReadonlySet<number>;
}): Promise<number> {
   refuseUnderSimulation("expiring a storage destination's snapshots");
   const { destinationName, destinationConnection, snapshots, keep } = params;
   if (snapshots.length === 0 || !isCatalogDestination(destinationConnection)) {
      return 0;
   }
   return withLockedDestination(
      destinationName,
      destinationConnection,
      "expire",
      async (session) => {
         const { head, listed } = await headAndSnapshots(
            session,
            destinationName,
            "true",
         );
         const present = new Set(listed);
         const expire = expirableSnapshots(
            [...snapshots.filter((s) => present.has(s)), ...head],
            keep,
         );
         const call = expireSnapshotsSql(destinationName, expire);
         if (call) await session.runSQL(call);
         return expire.length;
      },
   );
}

/**
 * Reclaim object-storage bytes in a DuckLake destination.
 *
 * Dropping a DuckLake table only retires it in the catalog; its files stay while
 * any snapshot between its creation and its drop survives, whoever committed
 * it. Two calls, in order:
 *
 *  1. `ducklake_expire_snapshots(versions => [...])` — forgets an explicit
 *     list, never the catalog's head. By `snapshotsOlderThan`: every older
 *     snapshot but an extract generation's (domain/extract_snapshots.ts), which
 *     a bound manifest or a serving replica may read `AT (VERSION => …)`. By
 *     `snapshots`: those listed, a generation's included, but each `holding`
 *     says is held; this server cannot see every replica's binding, so the
 *     caller names only what no other reader reads.
 *  2. `ducklake_cleanup_old_files(older_than)` — deletes files scheduled before
 *     `filesOlderThan`, protecting a reader still scanning a just-expired
 *     snapshot.
 *
 * NOT `CHECKPOINT` or `ducklake_delete_orphaned_files`: both delete untracked
 * files, which include another catalog's live files on a shared data path and a
 * concurrent build's uncommitted ones. Non-DuckLake destinations are refused.
 */
export async function cleanupStorageFiles(
   params: {
      destinationName: string;
      destinationConnection: ApiConnection;
      filesOlderThan: Date;
   } & (
      | { snapshotsOlderThan: Date; snapshots?: never; holding?: never }
      | {
           snapshots: readonly number[];
           holding: HoldingSnapshots;
           snapshotsOlderThan?: never;
        }
   ),
): Promise<StorageFileCleanupResult> {
   refuseUnderSimulation("cleaning up a storage destination's files");
   const { destinationName, destinationConnection, filesOlderThan } = params;
   if (!isCatalogDestination(destinationConnection)) {
      throw new BadRequestError(
         `Storage destination '${destinationName}' is type ` +
            `'${destinationConnection.type ?? ""}'; file cleanup applies only to ` +
            `'ducklake' destinations.`,
      );
   }
   const locked = <T>(fn: (session: DuckDBConnection) => Promise<T>) =>
      withLockedDestination(
         destinationName,
         destinationConnection,
         "cleanup",
         fn,
      );
   const deleteOldFiles = async (session: DuckDBConnection) =>
      // Counted only, and read whole: a limit would fail a cleanup that
      // already ran.
      resultRows(
         await session.runSQL(
            `CALL ducklake_cleanup_old_files('${escapeSQL(destinationName)}', older_than => ` +
               `TIMESTAMPTZ '${filesOlderThan.toISOString()}')`,
            { rowLimit: Number.MAX_SAFE_INTEGER },
         ),
      ).length;
   if (params.snapshots === undefined) {
      const { snapshotsOlderThan } = params;
      return locked(async (session) => ({
         ...(await expireOlder(session, destinationName, snapshotsOlderThan)),
         deletedFiles: await deleteOldFiles(session),
      }));
   }
   // The files go after the holds are let go: deleting them can take a while,
   // and frees nothing a holder reads.
   const expiry = await params.holding((held) =>
      locked((session) =>
         expireListed(session, destinationName, params.snapshots, held),
      ),
   );
   return { ...expiry, deletedFiles: await locked(deleteOldFiles) };
}

async function expireVersions(
   session: DuckDBConnection,
   catalog: string,
   versions: number[],
   kept: KeptSnapshot[],
): Promise<SnapshotExpiry> {
   const call = expireSnapshotsSql(catalog, versions);
   // Read whole: a limit would fail an expiry that already ran.
   if (call) {
      await session.runSQL(call, { rowLimit: Number.MAX_SAFE_INTEGER });
   }
   return { expiredSnapshots: versions.length, expired: versions, kept };
}

async function expireOlder(
   session: DuckDBConnection,
   catalog: string,
   olderThan: Date,
): Promise<SnapshotExpiry> {
   const { head, listed } = await headAndSnapshots(
      session,
      catalog,
      `snapshot_time < TIMESTAMPTZ '${olderThan.toISOString()}'`,
   );
   const tagged = await taggedSnapshots(
      async (sql) => resultRows(await runSQLBounded(session, sql)),
      catalog,
      undefined,
   );
   return expireVersions(
      session,
      catalog,
      expirableSnapshots(
         [...listed, ...head],
         new Set(tagged.map((t) => t.snapshot)),
      ),
      head
         .filter((s) => listed.includes(s))
         .map((snapshotId) => ({ snapshotId, reason: "latest" })),
   );
}

async function expireListed(
   session: DuckDBConnection,
   catalog: string,
   snapshots: readonly number[],
   held: ReadonlyMap<number, SnapshotHold>,
): Promise<SnapshotExpiry> {
   const { head, listed } = await headAndSnapshots(session, catalog, "true");
   const present = new Set(listed);
   return expireVersions(
      session,
      catalog,
      expirableSnapshots(
         [...snapshots.filter((s) => present.has(s)), ...head],
         new Set(held.keys()),
      ),
      snapshots.flatMap((snapshotId) => {
         const reason = head.includes(snapshotId)
            ? "latest"
            : !present.has(snapshotId)
              ? "not-found"
              : held.get(snapshotId);
         return reason ? [{ snapshotId, reason }] : [];
      }),
   );
}
