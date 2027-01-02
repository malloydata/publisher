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
import { errorCodeOf } from "../../../error_code";
import { BadRequestError, StorageCatalogNotFoundError } from "../../../errors";
import { logger } from "../../../logger";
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
import {
   listedItems,
   snapshotIdOf,
   taggedSnapshots,
} from "../domain/extract_snapshots";
import {
   assertSupportedDestination,
   destinationAllowlist,
   lockDownDestinationSession,
   isCatalogDestination,
   requireDuckLakeConfig,
   withDestinationSession,
   withIsolatedSession,
} from "./materialization_build_session";
import { generationTableSnapshots } from "./extract_catalog";
import { runSQLBounded } from "../../core/bounded_sql";
import { errMessage } from "../../../utils";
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
   /**
    * Read in the drop's own transaction, before it: a throw drops nothing.
    * A drop that loses to another writer of the table (a build's swap,
    * another drop) runs again from the check, on what that writer left.
    * DuckLake sees no conflict with rows added to the table, or a comment
    * put on it, by a commit that lands between the check and the drop's own.
    */
   check?: (session: DuckDBConnection) => Promise<void>;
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
         const drop = dropStorageTableSql(
            destinationName,
            physicalTableName,
            schema,
         );
         let dropErr: unknown;
         try {
            if (params.check) {
               await dropChecked(session, drop, params.check);
            } else {
               await session.runSQL(drop);
            }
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

/** How often a checked drop runs before another writer's conflict is its answer. */
const CHECKED_DROP_ATTEMPTS = 3;

/** `check`, then `drop`, in one transaction; see {@link dropStorageTable}. */
async function dropChecked(
   session: DuckDBConnection,
   drop: string,
   check: (session: DuckDBConnection) => Promise<void>,
): Promise<void> {
   for (let attempt = 1; ; attempt++) {
      await session.runSQL("BEGIN TRANSACTION");
      try {
         await check(session);
         await session.runSQL(drop);
         await session.runSQL("COMMIT");
         return;
      } catch (err) {
         await session.runSQL("ROLLBACK").catch(() => undefined);
         if (
            attempt === CHECKED_DROP_ATTEMPTS ||
            !/Transaction conflict/i.test(errMessage(err))
         ) {
            throw err;
         }
      }
   }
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

/** What the admin listener shares its process with: serving (and builds), or nothing. */
export type AdminListener = "serving" | "admin-only";

/** Why a snapshot an expiry was asked for, or cut off, stays; a release may add reasons. */
export interface KeptSnapshot {
   snapshotId: number;
   reason: "LATEST" | "EXTRACT_GENERATION" | "SERVING_LISTENER";
}

/** A file cleanup that failed after its expiry committed; a release may add reasons. */
export interface FileCleanupError {
   reason: "FILE_CLEANUP_FAILED";
   message: string;
}

/** What one expiry reclaimed, and left. */
interface SnapshotExpiry {
   expired: number[];
   kept: KeptSnapshot[];
   /** Ids asked for that the catalog does not hold. */
   notFound: number[];
}

/** What one storage file cleanup reclaimed. */
interface StorageFileCleanupResult extends SnapshotExpiry {
   deletedFiles: number;
   fileCleanupError?: FileCleanupError;
}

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
 * The catalog's head (none only from SQL NULL) and, as one row (a session caps
 * the rows a statement answers), its snapshots matching `where`. Throws when
 * the answer is not that.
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
      head: row?.head === null ? [] : [snapshotIdOf(row?.head)],
      listed: listedItems(row?.l).map(snapshotIdOf),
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
      async (session) =>
         (
            await expireListed(
               session,
               destinationName,
               snapshots,
               "EXTRACT_GENERATION",
               async () => keep,
            )
         ).expired.length,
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
 *     list, never the catalog's head, and never a protected snapshot
 *     ({@link protectedSnapshots}). By `snapshotsOlderThan`: every older one
 *     but every extract generation's. By `snapshots`: those listed; on a
 *     `serving` listener but every extract generation's, on an `admin-only`
 *     one but each live generation table's newest. No manifest is read, so on
 *     an `admin-only` listener the caller's list is the only other guard.
 *  2. `ducklake_cleanup_old_files(older_than)` — deletes files scheduled before
 *     `filesOlderThan`, protecting a reader still scanning a just-expired
 *     snapshot. A failure here, once something has expired, is answered as
 *     `fileCleanupError`, not thrown.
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
      | { snapshotsOlderThan: Date; snapshots?: never; listener?: never }
      | {
           snapshots: readonly number[];
           listener: AdminListener;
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
   return withLockedDestination(
      destinationName,
      destinationConnection,
      "cleanup",
      async (session) => {
         const expiry =
            params.snapshots === undefined
               ? await expireOlder(
                    session,
                    destinationName,
                    params.snapshotsOlderThan,
                 )
               : await expireListed(
                    session,
                    destinationName,
                    params.snapshots,
                    params.listener === "serving"
                       ? "SERVING_LISTENER"
                       : "EXTRACT_GENERATION",
                    (present) =>
                       protectedSnapshots(
                          session,
                          destinationName,
                          params.listener === "serving"
                             ? undefined
                             : {
                                  present,
                                  metadataSchema:
                                     destinationConnection.ducklakeConnection
                                        ?.catalog?.metadataSchema || undefined,
                               },
                       ),
                 );
         // Each expiry above has committed: the only record of what went.
         const gone = expiry.expired.length > 0;
         if (gone) {
            logger.info("Expired a catalog's snapshots", {
               destination: destinationName,
               // A cut-off's ids have no bound; a list's are the caller's.
               ...(params.snapshots === undefined
                  ? {
                       count: expiry.expired.length,
                       lowest: expiry.expired[0],
                       highest: expiry.expired.at(-1),
                    }
                  : { snapshots: expiry.expired }),
            });
         }
         try {
            // Counted only, and read whole: a limit would fail a cleanup that
            // already ran.
            const deletedFiles = resultRows(
               await session.runSQL(
                  `CALL ducklake_cleanup_old_files('${escapeSQL(destinationName)}', older_than => ` +
                     `TIMESTAMPTZ '${filesOlderThan.toISOString()}')`,
                  { rowLimit: Number.MAX_SAFE_INTEGER },
               ),
            ).length;
            return { ...expiry, deletedFiles };
         } catch (error) {
            if (!gone) throw error;
            const code = errorCodeOf(error);
            logger.warn(
               "Could not delete a catalog's retired files after expiring snapshots; a later expiry deletes them",
               { destination: destinationName, code },
            );
            return {
               ...expiry,
               deletedFiles: 0,
               // The code only: a driver's text can quote a credential.
               fileCleanupError: {
                  reason: "FILE_CLEANUP_FAILED",
                  message: `The snapshots were expired, but deleting retired files failed (${code}). A later expiry deletes them.`,
               },
            };
         }
      },
   );
}

/**
 * The snapshots an expiry leaves though they are not the head: every extract
 * generation's, which a server may read `AT (VERSION => …)`; or, given
 * `newestAmong`, only the newest of those present that changed each live
 * generation table.
 */
async function protectedSnapshots(
   session: DuckDBConnection,
   catalog: string,
   newestAmong?: {
      present: ReadonlySet<number>;
      metadataSchema: string | undefined;
   },
): Promise<Set<number>> {
   const run = async (sql: string) =>
      resultRows(await runSQLBounded(session, sql));
   const tagged = new Set(
      (await taggedSnapshots(run, catalog, undefined)).map((t) => t.snapshot),
   );
   if (!newestAmong) return tagged;
   const { present, metadataSchema } = newestAmong;
   const changed = await generationTableSnapshots(run, catalog, metadataSchema);
   return new Set(
      changed.flatMap((ids) =>
         ids.filter((s) => tagged.has(s) && present.has(s)).slice(-1),
      ),
   );
}

/** Expire exactly `versions`, and answer the ids the catalog says it expired. */
async function expireVersions(
   session: DuckDBConnection,
   catalog: string,
   versions: number[],
): Promise<number[]> {
   const call = expireSnapshotsSql(catalog, versions);
   if (!call) return [];
   // Read whole: a limit would fail an expiry that already ran.
   const gone = resultRows(
      await session.runSQL(call, { rowLimit: Number.MAX_SAFE_INTEGER }),
   );
   return gone.map((r) => Number(r.snapshot_id)).sort((a, b) => a - b);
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
   // Read after the listing, so a commit in between is in neither.
   const keep = await protectedSnapshots(session, catalog);
   return {
      expired: await expireVersions(
         session,
         catalog,
         expirableSnapshots([...listed, ...head], keep),
      ),
      kept: head
         .filter((s) => listed.includes(s))
         .map((snapshotId) => ({ snapshotId, reason: "LATEST" })),
      notFound: [],
   };
}

/**
 * Expire those of `snapshots` the catalog holds, but its head and each that
 * `protectedAmong` the present ones names (kept for `reason`), and answer what
 * became of each.
 */
async function expireListed(
   session: DuckDBConnection,
   catalog: string,
   snapshots: readonly number[],
   reason: Exclude<KeptSnapshot["reason"], "LATEST">,
   protectedAmong: (
      present: ReadonlySet<number>,
   ) => Promise<ReadonlySet<number>>,
): Promise<SnapshotExpiry> {
   const { head, listed } = await headAndSnapshots(session, catalog, "true");
   const present = new Set(listed);
   // Read after the listing: a commit in between is not listed, and cannot
   // take the place of the newest among those that are.
   const keep = await protectedAmong(present);
   const found = snapshots.filter((s) => present.has(s));
   const kept = found.flatMap((snapshotId): KeptSnapshot[] =>
      head.includes(snapshotId)
         ? [{ snapshotId, reason: "LATEST" }]
         : keep.has(snapshotId)
           ? [{ snapshotId, reason }]
           : [],
   );
   const expired = await expireVersions(
      session,
      catalog,
      expirableSnapshots([...found, ...head], keep),
   );
   // Not from the listing alone: another expiry can remove a listed id before this one does.
   const answered = new Set([...expired, ...kept.map((k) => k.snapshotId)]);
   return {
      expired,
      kept,
      notFound: snapshots.filter((s) => !answered.has(s)),
   };
}
