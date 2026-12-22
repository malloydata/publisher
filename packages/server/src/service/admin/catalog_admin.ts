// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admin API's domain (admin-api-doc.yaml): the DuckLake catalogs in one
 * configured Postgres database, their schemas and tables, and their snapshots.
 *
 * Nothing here is registered or stored. A catalog is a Postgres schema holding
 * DuckLake's `ducklake_metadata` table, named by that schema; its data path,
 * encryption and settings are what it recorded at its creation. The listener is
 * configured once (`PUBLISHER_ADMIN_CATALOG_DATABASE`, the storage credential),
 * so no request carries a credential and no response returns one.
 *
 * Every attach acts as the catalog's owner (`options=-crole=<owner>`) when the
 * configured role is not it, so a table an orchestrator's admin role creates is
 * owned by the role that owns the catalog and its grants keep applying.
 */

import { isDuckDBOutOfMemory } from "../../driver_errors";
import { settings } from "../../settings";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { randomUUID } from "crypto";
import { Client, type QueryConfig } from "pg";
import type { components } from "../../api";
import { BadRequestError, ConflictError } from "../../errors";
import { logger } from "../../logger";
import { isSafePackageName } from "../../path_safety";
import { countLoadRejection, LoadSlots } from "../query/query_concurrency";
import {
   attachDuckLakeForCreate,
   attachDuckLakeReadOnly,
   attachDuckLakeReadWrite,
} from "../connections/connection";
import {
   isDuckLakeInitRace,
   READABLE_SCHEMA_NAME,
   RESERVED_SCHEMA_NAMES,
   SYSTEM_SCHEMAS,
} from "../connections/types/ducklake";
import {
   METADATA_CATALOG_PREFIX,
   metadataCatalogRef,
   type PartitionKey,
   tablePartitionKeys,
} from "../connections/types/ducklake_catalog";
import { destinationOverlaps } from "../connections/destination_overlap";
import {
   applySessionResourceLimits,
   escapeSQL,
} from "../duckdb/duckdb_session_setup";
import type { LoadedEnvironmentsReader } from "../server_root/environment_ports";
import {
   connectionStringWithApplicationName,
   connectPgClient,
   capPostgresAttachPool,
   createPgAttachSecret,
   pgClientConfig,
} from "../connections/postgres_conninfo";
import {
   CommitOutcomeUnknownError,
   createIsolatedBuildSession,
   inTransaction,
   type IsolatedSessionConnection,
} from "../materialization/run/materialization_build_session";
import {
   cleanupStorageFiles,
   dropStorageTable,
   schemaExists,
   SnapshotHoldersUnreadableError,
   type HoldingSnapshots,
   type KeptSnapshot,
   type SnapshotHold,
} from "../materialization/run/storage_admin";
import { parseS3Endpoint } from "../connections/gcs_s3_utils";
import { canonicalSha } from "../core/package_revision";
import { errorCodeOf } from "../../error_code";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import { quoteIdentifier, sqlString } from "../core/quoting";
import { reservedCatalogNameRefusal } from "../core/reserved_catalog_names";
import { refuseUnderSimulation } from "../core/simulation";
import { containsStatementSeparator } from "../duckdb/single_select";
import { withStatementUsage } from "../connections/statement_usage";
import {
   COPY_RECORD_PREFIX,
   type CompactionResult,
   type CopyRecord,
   DEFINE_RECORD_PREFIX,
   LOAD_COMMIT_AUTHOR,
   LOAD_RECORD_PREFIX,
   type LoadFormat,
   type LoadOptions,
   type LoadRecord,
   type LoadOutcome,
   type LoadResult,
   CommittedLoadError,
   FlushOutcomeUnknownError,
   LoadRefusalError,
   PostApplyError,
   checkFilesPresent,
   compactionMessage,
   compactStorageTable,
   defineStorageTable,
   schemaDroppedMeanwhile,
   flushCommittedLoad,
   loadStorageTable,
   mergeStorageTable,
   quotedList,
   tableFileMissing,
} from "./storage_table_load";
import { runSQLBounded } from "../core/bounded_sql";
import {
   lostCreateRace,
   parseOwnedTableComment,
   readDuckLakeTableStats,
} from "../materialization";
import { sha256Hex, short } from "../address/digest";

type ApiConnection = components["schemas"]["Connection"];
type DucklakeStorage = NonNullable<
   components["schemas"]["DucklakeConnection"]["storage"]
>;

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;
/** A role name safe in a libpq `options=-crole=` value, hyphens included (`<prefix>-ducklake`). */
const ROLE = /^[A-Za-z_][A-Za-z0-9_-]*$/;
/** Refused on a schema create or drop and on a load; `main` is DuckLake's default and cannot be dropped. */
const RESERVED_SCHEMAS = ["main", ...RESERVED_SCHEMA_NAMES];
/** DuckLake's interval spelling for `delete_older_than`, e.g. `1 day`, `12 hours`. */
const INTERVAL = /^(\d+) (second|minute|hour|day|week)s?$/;
/** Used by a snapshot delete when the catalog records no file-deletion grace. */
const DEFAULT_FILE_DELETION_GRACE = "1 day";
/** The longest `Idempotency-Key`, as the v1 API allows. */
const MAX_IDEMPOTENCY_KEY = 255;
/** A load's id: the UUID this server minted, which a read matches before it asks the catalog database. */
const LOAD_ID =
   /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** An admin refusal: its HTTP status, the machine-readable `reason`, the `detail` a caller can act on, and any response `headers`. */
export class CatalogAdminError extends Error {
   constructor(
      readonly status: number,
      readonly reason: string,
      message: string,
      readonly detail?: Record<string, unknown>,
      readonly headers?: Record<string, string>,
   ) {
      super(message);
   }
}

const notFound = (name: string) =>
   new CatalogAdminError(
      404,
      "CATALOG_NOT_FOUND",
      `No DuckLake catalog named '${name}' in the catalog database.`,
   );
const badRequest = (message: string) =>
   new CatalogAdminError(400, "INVALID_REQUEST", message);
/** A refusal to write a table a build marked as its own, with no `detail`: the message names the holder for the operator, as the serving API's refusal does not. */
export const tableOwnedElsewhere = (
   schema: string,
   table: string,
   owner: string,
) => {
   const [environment, pkg, ...extra] = owner.split("/");
   // A mark can be forged through the catalog, so only two plain names make a URL.
   const plainOwner =
      extra.length === 0 &&
      isSafePackageName(environment) &&
      isSafePackageName(pkg);
   const packageRoute = `/api/v0/environments/${environment}/packages/${pkg}`;
   const checks =
      "which checks whether the package still serves the table; the admin API's table DELETE does not";
   // An extract's tables sit in a destination, and its head table is dropped by no route.
   const drop = !plainOwner
      ? ""
      : /__head$/.test(table)
        ? " It is an extract's head table, which no route drops: leave it alone."
        : ` To drop it, use that package's drop route on the serving API (DELETE ${packageRoute}/${
             /__g\d+$/.test(table)
                ? "storageDestinations/{destinationName}"
                : "connections/{connectionName}"
          }/materializedTables/{tableName}), ${checks}.`;
   const named = owner.length > 200 ? `${owner.slice(0, 200)}…` : owner;
   return new CatalogAdminError(
      409,
      "TABLE_OWNED_ELSEWHERE",
      `Table '${schema}.${table}' is a table a materialization of '${named}' built, so it is not written. ` +
         `Write another table.${drop}`,
   );
};
/** A refusal to start or finish a load (503 `LOAD_BUSY`), counted by what was busy. */
const loadBusy = (
   cause: "slot" | "lock" | "lost" | "predecessor",
   message: string,
) => {
   countLoadRejection(cause);
   return new CatalogAdminError(503, "LOAD_BUSY", message, { cause });
};

/** A keyed write whose key is held by a write that has not ended (409), counted by what held it: the caller resends, and the resend replays it. */
const loadInProgress = (
   cause: "predecessor" | "in_progress",
   message: string,
) => {
   countLoadRejection(cause);
   return new CatalogAdminError(409, "LOAD_IN_PROGRESS", message, undefined, {
      "Retry-After": "10",
   });
};

/** A table whose files are missing from storage (DuckLake issue 1985 deletes a lost-reply commit's), named by the commit that lost them when known (a load has an `id`, a copy says `what`, else it is a compaction); only a restore from the snapshot before it repairs it, or for a copy that created the table, deleting it. `takesKey` is whether the write has an `Idempotency-Key` to retry with; `lastGood` is a snapshot known good when the commit that lost them is not known, which the restore then names. `detail` carries whichever of the load `id`, the losing `snapshotId` and the `lastGoodSnapshotId` to restore from are known, the last as the message names it. */
const loadFilesLost = (
   lost?: { id?: string; snapshotId: number; what?: "copy"; created?: boolean },
   cause?: unknown,
   takesKey = true,
   lastGood?: number,
) => {
   logger.error("A table's files are missing from storage", {
      ...(lost ?? {}),
      ...(lastGood === undefined ? {} : { lastGoodSnapshot: lastGood }),
      ...(cause === undefined
         ? {}
         : { error: redactSecrets(errMessage(cause), "operator") }),
   });
   const committed = !lost
      ? ""
      : lost.id
        ? `; load ${lost.id} committed snapshot ${lost.snapshotId}`
        : `; a ${lost.what ?? "compaction"} committed snapshot ${lost.snapshotId}`;
   // The table did not exist before a copy that created it, so there is no snapshot to restore from.
   const restoreFrom = lost
      ? lost.created
         ? undefined
         : lost.snapshotId - 1
      : lastGood;
   const restore =
      restoreFrom === undefined
         ? "the snapshot before the one that lost its files"
         : `snapshot ${restoreFrom}, the last known good`;
   const rebuild = lost?.created
      ? "Delete the table, then send the copy again"
      : `Have the table exported from ${restore}, then rebuild it from that export`;
   return new CatalogAdminError(
      424,
      "LOAD_FILES_LOST",
      `Files the table needs are missing from storage, so reads of it fail${committed}. ${rebuild}.${
         takesKey
            ? " A retry with the same Idempotency-Key answers this until then."
            : ""
      }`,
      lost || restoreFrom !== undefined
         ? {
              ...(lost?.id ? { id: lost.id } : {}),
              ...(lost ? { snapshotId: lost.snapshotId } : {}),
              ...(restoreFrom === undefined
                 ? {}
                 : { lastGoodSnapshotId: restoreFrom }),
           }
         : undefined,
   );
};

/** A read of the catalog database, rows out. */
type CatalogQuery = (sql: string) => Promise<Record<string, unknown>[]>;

/** What {@link CatalogAdmin.withTableLock} hands its callback. */
export interface TableLock {
   /** Reads the catalog database on the lock's own connection. */
   pg: CatalogQuery;
   /** Reads as `pg` does, for after a commit: a failure stays the plain error, since a 503 `LOAD_BUSY` would say nothing was written. */
   pgAfterCommit: CatalogQuery;
   /**
    * Throws 503 `LOAD_BUSY` when the lock's connection is gone. A session lock
    * dies with its connection, so call it right before the commit it guards.
    */
   assertLockHeld: () => Promise<void>;
   /** The `application_name` this table's load sessions connect to the catalog database with. */
   tag: string;
   /**
    * Ends every backend in this database carrying `tag` (an earlier load's
    * lingering catalog connection) and waits for each to exit, which makes a
    * commit it had in doubt final: aborted, or committed. `stuck` are the pids
    * that were still there when their wait ran out.
    */
   fence: () => Promise<{ ended: number; stuck: number[] }>;
   /** On a keyed write that went on past its early read: the newest snapshot that read scanned, which the read after the fence starts above. */
   scanned?: number;
}

/** A keyed write's way into {@link CatalogAdmin.withTableLock}: the key, and how to find what it already committed. */
export interface Arrival<T> {
   /** The SHA-256 of the `Idempotency-Key`. */
   keyDigest: string;
   /** Reads, holding only the key's lock and no slot, what the key committed: the replay to run, else the newest snapshot it scanned. Throws the refusal for a key reused with another request. */
   find: (
      pg: CatalogQuery,
   ) => Promise<
      { replay: (lock: TableLock) => Promise<T> } | { scanned: number }
   >;
}

/** A write's `Idempotency-Key` digest, and the replay of what the key committed for a request. */
interface Keyed<T> {
   keyDigest: string;
   /** Throws a reused key's 409 in the outer call, with no I/O, so it needs no table lock; the returned function does the replay's I/O. */
   replayOf: (found: KeyedWrite) => (lock: TableLock) => Promise<T>;
}

/** How long a keyed write waits for a running write of its key. */
const ARRIVAL_WAIT_MILLIS = 30_000;
/** How much longer than the wait the client reads for the answer to it, so the client never cuts a wait short. */
const ARRIVAL_READ_MARGIN_MILLIS = 5_000;

/** Postgres's advisory-lock key for a table's name, as {@link tableLockName} spells it. */
const TABLE_LOCK_KEY = "hashtextextended($1, 0)";

/** A table's name within a catalog, folded as the engine folds it: how a load's record and the table's lock name it. */
const foldedTableName = (schema: string, table: string) =>
   `${schema.toLowerCase()}.${table.toLowerCase()}`;

/** A catalog's create lock name, which no table's or schema's lock name can spell. */
const catalogCreateLockName = (catalog: string) => `create:${catalog}`;

/** How long a create waits for a running create of the same catalog. */
const CREATE_WAIT_MILLIS = 30_000;

/** How long the fence waits for each backend it ends. */
const FENCE_WAIT_MILLIS = 3_000;

/** A table's lock name: the folded table name under the catalog as given. */
const tableLockName = (catalog: string, schema: string, table: string) =>
   `${catalog}.${foldedTableName(schema, table)}`;

/** A schema's lock name, which no table's lock name can spell: every table write holds it shared, a schema DELETE exclusive. */
const schemaLockName = (catalog: string, schema: string) =>
   `schema:${catalog}.${schema.toLowerCase()}`;

export interface CatalogAdminConfig {
   /** A libpq connection string (keyword or URI form) for the catalog database. */
   catalogDatabase: string;
   /** The storage credential every catalog's data path is read and written with. */
   storage?: Omit<DucklakeStorage, "bucketUrl">;
   /** Internal: bounds a query on a table lock's connection (default 30 s); specs shorten it. */
   lockQueryTimeoutMillis?: number;
   /** How many heavy writes this process runs at once (`admin.loadSlots`); one when absent. */
   loadSlots?: number;
   /** Internal: how long a write waits for a load slot (default 60 s); specs shorten it. */
   loadSlotWaitMillis?: number;
   /** Internal: how long a keyed write waits for a running write of its key (default 30 s); specs shorten it. */
   arrivalWaitMillis?: number;
}

/**
 * Reads the listener's configuration (the `admin.*` settings). Null when no
 * catalog database is set: the routes then answer 503, so a listener started
 * for nothing else still serves its health endpoints. A storage setting that
 * cannot be used throws, so a typo fails startup.
 */
export function catalogAdminConfig(): CatalogAdminConfig | null {
   const catalogDatabase = settings.get("admin.catalogDatabase");
   if (!catalogDatabase) return null;
   // A session acts as each catalog's owner through libpq `options`, which would
   // silently replace options given here; refuse them rather than drop them.
   if (/(^|[\s?&])options=/i.test(catalogDatabase)) {
      throw new Error(
         "PUBLISHER_ADMIN_CATALOG_DATABASE must not set `options`: the admin API sets the session role per catalog. Set server parameters on the role or database instead (ALTER ROLE … SET).",
      );
   }
   // The load lock's client reads this string too; a form it cannot use fails startup, not every load.
   pgClientConfig("PUBLISHER_ADMIN_CATALOG_DATABASE", catalogDatabase);
   const provider = settings.get("admin.storage.provider");
   const keyId = settings.get("admin.storage.keyId");
   const secret = settings.get("admin.storage.secret");
   const region = settings.get("admin.storage.region");
   const endpoint = settings.get("admin.storage.endpoint");
   const accountName = settings.get("admin.storage.accountName");
   let storage: CatalogAdminConfig["storage"];
   switch (provider) {
      case undefined:
         storage = undefined;
         break;
      case "s3":
         if (!keyId || !secret) {
            throw new Error(
               "PUBLISHER_ADMIN_STORAGE_PROVIDER=s3 needs PUBLISHER_ADMIN_STORAGE_KEY_ID and PUBLISHER_ADMIN_STORAGE_SECRET.",
            );
         }
         if (endpoint) {
            try {
               parseS3Endpoint(endpoint);
            } catch (error) {
               throw new Error(
                  `PUBLISHER_ADMIN_STORAGE_ENDPOINT: ${(error as Error).message}`,
               );
            }
         }
         storage = {
            s3Connection: {
               provider: "config",
               accessKeyId: keyId,
               secretAccessKey: secret,
               region,
               endpoint,
            },
         };
         break;
      case "s3_credential_chain":
         storage = {
            s3Connection: {
               provider: "credential_chain",
               region,
            },
         };
         break;
      case "gcs":
         if (!keyId || !secret) {
            throw new Error(
               "PUBLISHER_ADMIN_STORAGE_PROVIDER=gcs needs PUBLISHER_ADMIN_STORAGE_KEY_ID and PUBLISHER_ADMIN_STORAGE_SECRET (an HMAC key pair).",
            );
         }
         storage = { gcsConnection: { keyId, secret } };
         break;
      case "azure_credential_chain":
         if (!accountName || !/^[a-z0-9]{3,24}$/.test(accountName)) {
            throw new Error(
               "PUBLISHER_ADMIN_STORAGE_PROVIDER=azure_credential_chain needs PUBLISHER_ADMIN_STORAGE_ACCOUNT_NAME, the storage account (3 to 24 lowercase letters and digits).",
            );
         }
         storage = {
            azureConnection: { provider: "credential_chain", accountName },
         };
         break;
   }
   return {
      catalogDatabase,
      storage,
      loadSlots: settings.get("admin.loadSlots"),
   };
}

/** What a catalog records, and the bytes it holds. */
export interface Catalog {
   name: string;
   dataPath: string;
   encrypted: boolean;
   formatVersion: string;
   dataInliningRowLimit?: number;
   fileDeletionGrace?: string;
   sizeBytes: number;
   /** Present on a single catalog's read, not on the list. */
   schemas?: string[];
}

export interface CatalogTableSummary {
   name: string;
   sizeBytes: number;
   /** Live data files, and live delete files: what a compaction reduces. */
   fileCount: number;
   deleteFileCount: number;
}

/** A table of a catalog-wide listing, which names each table's schema. */
export interface CatalogTableListing extends CatalogTableSummary {
   schema: string;
}

export interface CatalogTable {
   schema: string;
   name: string;
   columns: { name: string; type: string }[];
   rowCount?: number;
   /** The partition spec in key order; empty when the table is not partitioned. */
   partitionedBy: PartitionKey[];
}

export interface CatalogSnapshot {
   id: number;
   time: string;
   changes: Record<string, unknown>;
   /** Who committed it, as DuckLake records it; null when none was set. */
   author: string | null;
   commitMessage: string | null;
}

/** A load that changed nothing: its counts and mode. It commits no snapshot, so it has no id. */
export interface LoadNoOp extends LoadResult {
   mode: "merge" | "replace";
}

/** A load that committed: also its id and its snapshot's number and time. */
export interface Load extends LoadNoOp {
   id: string;
   snapshotId: number;
   committedAt: string;
}

/** A load as a read answers it: also who committed its snapshot, and the message. */
export interface LoadRead extends Load {
   author: string | null;
   commitMessage: string | null;
}

/** A compaction as the admin API answers it: also the snapshots its steps committed, oldest first. */
export interface CompactionRead extends CompactionResult {
   snapshotIds: number[];
}

/** Appends a libpq `options` setting that makes the session act as `role`. */
export function connectionStringAsRole(
   connectionString: string,
   role: string | undefined,
): string {
   if (!role) return connectionString;
   // The owner comes from pg_namespace, and a Postgres role name may hold a
   // space or `=`: spliced unquoted, `x host=elsewhere` would re-point the
   // connection, credential and all. Only a role name that needs no quoting in
   // either connection-string form is acted as.
   if (!ROLE.test(role)) {
      throw new CatalogAdminError(
         409,
         "CATALOG_OWNER_UNSUPPORTED",
         `The catalog's owner role '${role}' is not a plain name (letters, digits, '_' or '-'), so no session can act as it.`,
      );
   }
   if (/^postgres(ql)?:\/\//i.test(connectionString)) {
      const sep = connectionString.includes("?") ? "&" : "?";
      return `${connectionString}${sep}options=${encodeURIComponent(`-crole=${role}`)}`;
   }
   return `${connectionString} options=-crole=${role}`;
}

/** A Postgres string literal, for SQL sent through `postgres_query`. */
const pgLiteral = (value: string) => sqlString(value, "postgres");

/** Postgres's own identifier quoting, for SQL sent through `postgres_query`. */
const pgIdent = (name: string) => quoteIdentifier(name, "postgres");

/** The refusal a failed create's removal raises on a catalog that holds tables. */
const HOLDS_TABLES = "the catalog holds tables";

/** What this server holds of a catalog's snapshots (Reclaimer.withSnapshotHolds). */
export type SnapshotHolds = <T>(
   lake: ApiConnection,
   fn: (held: ReadonlyMap<number, SnapshotHold>) => Promise<T>,
) => Promise<T>;

export class CatalogAdmin {
   /** This process's pool for heavy writes; specs hold a slot through it. */
   readonly slots: LoadSlots;

   /**
    * `environments` is read at each write for the destinations whose build
    * schema is refused, and `snapshotHolds` at each expiry by id for what
    * they hold; a standalone admin listener has neither.
    */
   constructor(
      private readonly config: CatalogAdminConfig,
      private readonly environments?: LoadedEnvironmentsReader,
      private readonly snapshotHolds?: SnapshotHolds,
   ) {
      this.slots = new LoadSlots(
         config.loadSlots ?? 1,
         config.loadSlotWaitMillis,
      );
   }

   /**
    * The table's live row count from the catalog's metadata alone (the stats
    * route's read), or undefined unless that gives it exactly. One transaction
    * makes the reader's statements one snapshot of the catalog database, so a
    * commit to the table in between cannot tear the count.
    */
   private async metadataRowCount(
      session: IsolatedSessionConnection,
      catalog: string,
      schema: string,
      table: string,
   ): Promise<number | undefined> {
      try {
         const stats = await inTransaction(
            session,
            `${q(catalog)}.${q(schema)}.${q(table)}`,
            () =>
               readDuckLakeTableStats(
                  (sql) => rows(session, sql),
                  [catalog, schema, table],
                  catalog,
                  "duckdb",
               ),
            "Failed to roll back a table's row-count read",
         );
         if (
            stats &&
            "rowCount" in stats &&
            stats.rowCount !== null &&
            !stats.rowCountBand
         ) {
            return stats.rowCount;
         }
         logger.debug("The catalog's metadata gives no exact row count", {
            table: `${catalog}.${schema}.${table}`,
            reason:
               stats && "unsupported" in stats
                  ? stats.unsupported
                  : "deletes the catalog does not account for",
         });
      } catch (error) {
         logger.warn("The catalog's metadata gave no row count", {
            error: redactSecrets(errMessage(error), "operator"),
         });
      }
      return undefined;
   }

   /**
    * Runs one heavy table write holding one of this process's load slots. A write
    * waits for a slot, then is refused (503 `LOAD_BUSY` `slot`), so the caller
    * retries, possibly on another replica.
    */
   async withLoadSlot<T>(fn: () => Promise<T>): Promise<T> {
      const slot = await this.slots.acquire();
      if (!slot) {
         throw loadBusy(
            "slot",
            `No load slot freed within ${this.slots.waitMillis / 1000} s; retry shortly.`,
         );
      }
      try {
         return await fn();
      } finally {
         slot.release();
      }
   }

   async listCatalogs(): Promise<Catalog[]> {
      return this.withCatalogDatabase(async (pg) => {
         const names = (await pg(
            "SELECT table_schema AS name FROM information_schema.tables " +
               "WHERE table_name = 'ducklake_metadata' ORDER BY 1",
         )) as { name: string }[];
         const catalogs: Catalog[] = [];
         // One catalog at a time, on the one connection: N catalogs never become
         // N concurrent queries on the catalog database. A schema whose name no
         // route could address is not listed, and one that holds a table named
         // ducklake_metadata without being a catalog is skipped, not fatal.
         for (const { name } of names) {
            if (!IDENT.test(name)) continue;
            try {
               catalogs.push(await this.describe(pg, name));
            } catch (error) {
               logger.warn(
                  "Skipped a schema that does not read as a DuckLake catalog",
                  {
                     catalog: name,
                     error: redactSecrets(
                        error instanceof Error ? error.message : String(error),
                        "operator",
                     ),
                  },
               );
            }
         }
         return catalogs;
      });
   }

   async getCatalog(name: string): Promise<Catalog> {
      attachableCatalogName(name, "catalog");
      const catalog = await this.withCatalogDatabase(async (pg) => {
         await this.requireCatalog(pg, name);
         return this.describe(pg, name);
      });
      catalog.schemas = await this.withAttached(name, "read", async (s) =>
         (
            (await rows(
               s,
               `SELECT schema_name FROM duckdb_schemas() WHERE database_name = '${escapeSQL(name)}' ORDER BY 1`,
            )) as { schema_name: string }[]
         ).map((r) => r.schema_name),
      );
      return catalog;
   }

   async createCatalog(request: {
      name?: unknown;
      dataPath?: unknown;
      encrypted?: unknown;
      dataInliningRowLimit?: unknown;
      fileDeletionGrace?: unknown;
      schemas?: unknown;
   }): Promise<Catalog> {
      refuseUnderSimulation("creating a catalog");
      const name = attachableCatalogName(request.name, "name");
      if (typeof request.dataPath !== "string" || !request.dataPath.trim()) {
         throw badRequest(
            "'dataPath' is required: where the catalog's files live.",
         );
      }
      const dataPath = request.dataPath.trim();
      const encrypted = request.encrypted ?? true;
      if (typeof encrypted !== "boolean") {
         throw badRequest("'encrypted' must be a boolean.");
      }
      const limit = optionalLimit(
         request.dataInliningRowLimit,
         "dataInliningRowLimit",
      );
      const grace = optionalGrace(request.fileDeletionGrace);
      const schemas = request.schemas ?? [];
      if (!Array.isArray(schemas)) {
         throw badRequest("'schemas' must be a list of names.");
      }
      const schemaNames = schemas.map((s) => schemaName(s, "schemas[]"));

      const exists = () =>
         new CatalogAdminError(
            409,
            "CATALOG_EXISTS",
            `A DuckLake catalog named '${name}' already exists.`,
         );
      // DuckLake's attach opens a catalog that exists as readily as it creates
      // one, so a create that lost the race to another would be handed the
      // winner's catalog as its own. Creates of one name therefore run one at a
      // time, each checking for the catalog under the lock.
      await this.withCatalogCreateLock(name, async (assertHeld, drop) => {
         const { owner, provisioned } = await this.withCatalogDatabase(
            async (pg) => {
               if (await this.catalogExists(pg, name)) throw exists();
               return {
                  owner: await this.schemaOwner(pg, name),
                  // A schema an orchestrator made for it: a failed create
                  // leaves it as it found it.
                  provisioned: await this.schemaExists(pg, name),
               };
            },
         );
         const { session, dispose, workDir } = createIsolatedBuildSession(
            `admin_create_${name}`,
         );
         let attached = false;
         // An ATTACH of this create's succeeded on a catalog the check did not
         // find, so a failure after it removes the catalog, when it can show
         // the catalog is its own (removeFailedCreate): a half-made catalog
         // would refuse a retry as existing.
         let made = false;
         let failed = false;
         try {
            await applySessionResourceLimits(session, {
               tempDirectory: workDir,
            });
            await assertHeld();
            await attachDuckLakeForCreate(
               session,
               name,
               this.ducklake(name, owner, dataPath),
               {
                  encrypted,
                  dataInliningRowLimit: limit,
                  // Set by the ATTACH statement itself: a failure in the setup
                  // after it (the storage secret) is this create's own, on the
                  // catalog it just made, and is surfaced as it is.
                  onAttached: () => {
                     attached = true;
                     made = true;
                  },
               },
            );
            // Whatever made a catalog in the window the lock cannot close (a
            // creator outside this API, between the check and the attach) is
            // refused before anything is written into it, when it says so.
            // One that does not, or a read here that fails, is not known to
            // be another's: the cleanup below checks again before it removes.
            const recorded = await this.withCatalogDatabase((pg) =>
               this.metadata(pg, name),
            );
            if ((recorded.encrypted === "true") !== encrypted) {
               // Another's, not this create's: left as it is.
               made = false;
               throw exists();
            }
            await setOptions(session, name, { limit, grace });
            for (const schema of schemaNames) {
               await session.runSQL(
                  `CREATE SCHEMA IF NOT EXISTS ${q(name)}.${q(schema)}`,
               );
            }
         } catch (error) {
            failed = true;
            // An attach that failed because a catalog appeared after the check:
            // DuckLake's own create race, or a catalog made with settings this
            // attach cannot open it with.
            if (
               !attached &&
               !(error instanceof CatalogAdminError) &&
               (isDuckLakeInitRace(error) ||
                  (await this.withCatalogDatabase((pg) =>
                     this.catalogExists(pg, name),
                  ).catch(() => false)))
            ) {
               logger.info(
                  "A catalog create met a catalog made after its check",
                  {
                     catalog: name,
                     error: redactSecrets(errMessage(error), "operator"),
                  },
               );
               throw exists();
            }
            throw this.redacted(error);
         } finally {
            await dispose();
            // After the session that attached it is gone, still under the
            // create lock, so no other create meets it half-made.
            if (failed && made) {
               await this.removeFailedCreate(name, {
                  owner,
                  provisioned,
                  encrypted,
                  execute: drop,
               });
            }
         }
      });
      logger.info("Created a DuckLake catalog", { catalog: name, encrypted });
      return this.getCatalog(name);
   }

   /**
    * Remove the catalog a failed create made, failing closed: only one that
    * records the encryption this create asked for and has never held a table
    * (no row in `ducklake_table`, checked under a lock in the same
    * transaction as the drop), so no data file names it. Anything else, or a
    * check that cannot be read, is left, logged, and the create's own error
    * surfaces. The lock serializes creates through this API, but not an
    * outside creator (another tool, or a read-write DuckLake attach of this
    * server's that makes a missing catalog) that made the catalog between the
    * check and the ATTACH: such a catalog, if it matches and holds no table,
    * is removed too, losing only its settings and schemas. It drops DuckLake's
    * metadata tables, and their schema unless it was there before (an
    * orchestrator's, provisioned for the catalog), as the schema's owner, as
    * the attach acted.
    */
   private async removeFailedCreate(
      name: string,
      {
         owner,
         provisioned,
         encrypted,
         execute,
      }: {
         owner: string | undefined;
         provisioned: boolean;
         encrypted: boolean;
         execute: (
            text: string,
            values?: unknown[],
         ) => Promise<Record<string, unknown>[]>;
      },
   ): Promise<void> {
      const schema = pgIdent(name);
      const leave = (reason: string, error?: unknown) =>
         logger.warn(
            "Left the catalog a failed create met: it could not be shown to be the create's own",
            {
               catalog: name,
               reason,
               ...(error !== undefined
                  ? { error: redactSecrets(errMessage(error), "operator") }
                  : {}),
            },
         );
      let recorded: Record<string, string>;
      try {
         recorded = await this.metadata((sql) => execute(sql), name);
      } catch (error) {
         leave("its recorded settings could not be read", error);
         return;
      }
      if ((recorded.encrypted === "true") !== encrypted) {
         leave("it records other encryption than the create asked for");
         return;
      }
      let tables: Record<string, unknown>[];
      try {
         tables = await execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = $1 AND tablename LIKE 'ducklake\\_%'",
            [name],
         );
      } catch (error) {
         leave("its tables could not be listed", error);
         return;
      }
      const statements = provisioned
         ? tables.map(
              (t) =>
                 `DROP TABLE IF EXISTS ${schema}.${pgIdent(String(t.tablename))}`,
           )
         : [`DROP SCHEMA IF EXISTS ${schema} CASCADE`];
      try {
         await execute(
            [
               "BEGIN",
               ...(owner ? [`SET LOCAL ROLE ${pgIdent(owner)}`] : []),
               `LOCK TABLE ${schema}.ducklake_table IN ACCESS EXCLUSIVE MODE`,
               `DO $$ BEGIN IF EXISTS (SELECT 1 FROM ${schema}.ducklake_table) THEN RAISE EXCEPTION '${HOLDS_TABLES}'; END IF; END $$`,
               ...statements,
               "COMMIT",
            ].join("; "),
         );
      } catch (error) {
         await execute("ROLLBACK").catch(() => undefined);
         leave(
            errMessage(error).includes(HOLDS_TABLES)
               ? "it holds tables"
               : "the removal failed",
            error,
         );
         return;
      }
      logger.info("Removed the catalog a failed create made", {
         catalog: name,
      });
   }

   async updateCatalog(
      name: string,
      request: { dataInliningRowLimit?: unknown; fileDeletionGrace?: unknown },
   ): Promise<Catalog> {
      refuseUnderSimulation("changing a catalog");
      const limit = optionalLimit(
         request.dataInliningRowLimit,
         "dataInliningRowLimit",
      );
      const grace = optionalGrace(request.fileDeletionGrace);
      await this.withAttached(name, "write", (s) =>
         setOptions(s, name, { limit, grace }),
      );
      return this.getCatalog(name);
   }

   /**
    * Creates a schema. Returns whether it is new: a schema that exists, or one
    * another request created first, is not an error.
    */
   async createSchema(
      name: string,
      schema: string,
      request: unknown,
      ifAbsent: boolean,
   ): Promise<{ schema: { name: string }; created: boolean }> {
      refuseUnderSimulation("creating a catalog schema");
      if (request && Object.keys(request).length > 0) {
         throw badRequest("The request takes no body.");
      }
      schemaName(schema, "schema");
      const created = await this.withAttached(name, "write", async (s) => {
         if (await schemaExists(s, name, schema)) return false;
         try {
            await s.runSQL(`CREATE SCHEMA ${q(name)}.${q(schema)}`);
         } catch (error) {
            if (lostCreateRace(error, "schema")) return false;
            throw error;
         }
         return true;
      });
      if (!created && ifAbsent) {
         throw new CatalogAdminError(
            412,
            "SCHEMA_EXISTS",
            `Schema '${schema}' already exists in catalog '${name}'.`,
         );
      }
      logger.info("Created a schema in a DuckLake catalog", {
         catalog: name,
         schema,
         created,
      });
      return { schema: { name: schema }, created };
   }

   /**
    * Drops a schema and every table in it. A schema that does not exist is not
    * an error. Holds the schema's lock exclusive across the drop, which every
    * table write holds shared ({@link withTableLock}): a write running is
    * refused here, and one starting is refused there (503 `LOAD_BUSY`), so the
    * CASCADE never drops a table a write is creating.
    */
   async deleteSchema(name: string, schema: string): Promise<void> {
      refuseUnderSimulation("deleting a catalog schema");
      identifier(schema, "schema");
      refuseReserved(schema);
      this.refuseDestinationSchema(name, schema);
      await this.withSchemaLock(name, schema, (assertHeld) =>
         this.withAttached(name, "write", async (s) => {
            // A session lock dies with its connection: checked last, right
            // before the statement it guards, as a load checks its table lock
            // before its commit.
            await assertHeld();
            // A sync or destination declared since admission owns the schema now; checked in memory, in the tick the drop is sent.
            this.refuseDestinationSchema(name, schema);
            await s.runSQL(
               `DROP SCHEMA IF EXISTS ${q(name)}.${q(schema)} CASCADE`,
            );
         }),
      );
      // A landing that ran while the drop was in flight recorded a receipt for a schema the drop then removed.
      const lake = this.connection(name, undefined);
      for (const environment of this.environments?.getLoadedEnvironments() ??
         []) {
         environment.forgetLanded(lake, schema);
      }
      logger.info("Dropped a schema from a DuckLake catalog", {
         catalog: name,
         schema,
      });
   }

   /** A schema's tables, or with no schema every table of the catalog's schemas. */
   async listTables(
      name: string,
      schema: string,
   ): Promise<CatalogTableSummary[]>;
   async listTables(name: string): Promise<CatalogTableListing[]>;
   async listTables(
      name: string,
      schema?: string,
   ): Promise<(CatalogTableSummary | CatalogTableListing)[]> {
      if (schema !== undefined) identifier(schema, "schema");
      return this.withAttached(name, "read", async (s) => {
         if (schema !== undefined) await requireSchema(s, name, schema);
         const tables = (await rows(
            s,
            `SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = '${escapeSQL(name)}' AND ` +
               (schema === undefined
                  ? `schema_name NOT IN (${quotedList(SYSTEM_SCHEMAS)}) ORDER BY 1, 2`
                  : `schema_name = '${escapeSQL(schema)}' ORDER BY 2`),
         )) as { schema_name: string; table_name: string }[];
         // ducklake_table_info names a table's schema by id; the catalog's own
         // schema table maps the name to it (the live row, end_snapshot null).
         const meta = metadataCatalogRef(name, name);
         const sizes = new Map<
            string,
            { bytes: number; files: number; deletes: number }
         >();
         for (const r of (await rows(
            s,
            `SELECT m.schema_name, i.table_name, i.file_size_bytes + i.delete_file_size_bytes AS bytes, ` +
               `i.file_count AS files, i.delete_file_count AS deletes ` +
               `FROM ducklake_table_info('${escapeSQL(name)}') i ` +
               `JOIN ${meta}.ducklake_schema m ON m.schema_id = CAST(i.schema_id AS BIGINT) ` +
               `AND m.end_snapshot IS NULL` +
               (schema === undefined
                  ? ""
                  : ` WHERE m.schema_name = '${escapeSQL(schema)}'`),
         )) as {
            schema_name: string;
            table_name: string;
            bytes: unknown;
            files: unknown;
            deletes: unknown;
         }[]) {
            sizes.set(`${r.schema_name}\u0000${r.table_name}`, {
               bytes: Number(r.bytes ?? 0),
               files: Number(r.files ?? 0),
               deletes: Number(r.deletes ?? 0),
            });
         }
         return tables.map((t) => {
            const size = sizes.get(`${t.schema_name}\u0000${t.table_name}`);
            return {
               ...(schema === undefined ? { schema: t.schema_name } : {}),
               name: t.table_name,
               sizeBytes: size?.bytes ?? 0,
               fileCount: size?.files ?? 0,
               deleteFileCount: size?.deletes ?? 0,
            };
         });
      });
   }

   async getTable(
      name: string,
      schema: string,
      table: string,
      /** `rowCount`: the count a write just committed, answered as it is. */
      options: { rowCount?: number } = {},
   ): Promise<CatalogTable> {
      identifier(schema, "schema");
      identifier(table, "table");
      return this.withAttached(name, "read", async (s) => {
         await requireTable(s, name, schema, table);
         const columns = (
            (await rows(s, `DESCRIBE ${q(name)}.${q(schema)}.${q(table)}`)) as {
               column_name: string;
               column_type: string;
            }[]
         ).map((c) => ({ name: c.column_name, type: c.column_type }));
         const rowCount =
            options.rowCount ??
            (await this.metadataRowCount(s, name, schema, table));
         // Every catalog this API manages keeps its metadata in the schema
         // named after it (see `ducklake`).
         const partitionedBy = await tablePartitionKeys(
            s,
            name,
            name,
            schema,
            table,
         );
         return {
            schema,
            name: table,
            columns,
            ...(rowCount === undefined ? {} : { rowCount }),
            partitionedBy,
         };
      });
   }

   /**
    * Creates or replaces a table from one object under the catalog's data path
    * (`source`), or defines one empty from the columns Parquet objects would
    * give it (`columnsFrom`, see {@link putDefinition}). `ifAbsent` refuses a
    * table that exists (the `If-None-Match: *` precondition). Returns the table
    * and whether it is new.
    */
   async putTable(
      name: string,
      schema: string,
      table: string,
      body: unknown,
      ifAbsent: boolean,
      idempotencyKey?: string,
   ): Promise<{ table: CatalogTable; created: boolean }> {
      refuseUnderSimulation("writing a catalog table");
      // Before the load slot, so a reserved name never waits for one.
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      const write = tableWrite(body);
      if ("columnsFrom" in write) {
         return this.putDefinition(
            name,
            schema,
            table,
            write.columnsFrom,
            ifAbsent,
            idempotencyKey,
         );
      }
      this.refuseDestinationSchema(name, schema);
      const { source } = write;
      const keyDigest = idempotencyKeyDigest(idempotencyKey);
      const requestDigest = canonicalSha(source);
      /** The copy a key committed, replayed only for the request it answered; the table is read once the lock is released. */
      const replayOf = (found: KeyedWrite) => {
         if (
            found.kind !== "copy" ||
            found.stored.requestDigest !== requestDigest
         ) {
            throw keyReused();
         }
         const earlier = found.stored;
         return async (lock: TableLock) => {
            await this.confirmReplay(lock, name, schema, table, {
               snapshotId: earlier.snapshotId,
               what: "copy",
               created: earlier.created,
            });
            return earlier.created;
         };
      };
      /** The table's rows as the committed load counted them; unknown for a replay. */
      let loadedRows: number | undefined;
      const created = await this.admitted(
         name,
         schema,
         table,
         keyDigest ? { keyDigest, replayOf } : undefined,
         async (lock) => {
            const { pg, tag, assertLockHeld } = lock;
            const owner = await this.schemaOwner(pg, name);
            const {
               exists,
               storedName,
               owner: marked,
            } = await readLiveTable(pg, name, schema, table);
            if (exists && ifAbsent) {
               throw tableExistsRefusal(name, schema, table);
            }
            if (marked !== undefined) {
               throw tableOwnedElsewhere(schema, table, marked);
            }
            // The engine resolves a name whatever its case, so a replace
            // spelled another way would rename the table it replaces.
            if (storedName !== undefined && storedName !== table) {
               throw tableNameCaseConflict(name, schema, table, storedName);
            }
            const mode = ifAbsent ? "create" : "replace";
            try {
               ({ rowCount: loadedRows } = await withStatementUsage(
                  {
                     environment: "",
                     connection: name,
                     // The admin API addresses a catalog by its own name.
                     catalog: name,
                     surface: "load",
                  },
                  () =>
                     loadStorageTable({
                        destinationName: name,
                        destinationConnection: this.connection(
                           name,
                           owner,
                           tag,
                        ),
                        schemaName: schema,
                        tableName: table,
                        uri: source.uri,
                        format: source.format,
                        options: source.options,
                        mode,
                        record: {
                           publisherTable: 1,
                           kind: "copy",
                           ...(keyDigest ? { keyDigest } : {}),
                           requestDigest,
                           created: !exists,
                        },
                        assertLockHeld,
                     }),
                  (r) => r.rowCount,
               ));
            } catch (error) {
               // Another create-only PUT won the race between the existence check
               // and the load: the same answer as if it had come first.
               if (ifAbsent && error instanceof ConflictError) {
                  throw tableExistsRefusal(name, schema, table);
               }
               const mapped = this.redacted(error);
               // Once the table is committed, "nothing was written" would mislead.
               return this.failedUnderLock(
                  error instanceof CommittedLoadError
                     ? mapped
                     : (this.tooLarge(mapped, "Write less") ?? mapped),
                  error,
                  assertLockHeld,
               );
            }
            logger.info("Loaded a table into a DuckLake catalog", {
               catalog: name,
               schema,
               table,
               format: source.format,
               created: !exists,
            });
            return !exists;
         },
      );
      // A committed write answers with the rows its load counted: no scan, so no slot to be refused.
      return {
         table: await this.getTable(name, schema, table, {
            rowCount: loadedRows,
         }),
         created,
      };
   }

   /**
    * Takes only the table's lock: no load slot, as it writes no data to queue
    * behind one, and no fence, which would end an in-doubt load's commit for an
    * optional call.
    */
   private async putDefinition(
      name: string,
      schema: string,
      table: string,
      definition: TableDefinition,
      ifAbsent: boolean,
      idempotencyKey: string | undefined,
   ): Promise<{ table: CatalogTable; created: true }> {
      refuseReserved(schema, TABLE_SCHEMA_HINT);
      this.refuseDestinationSchema(name, schema);
      if (!ifAbsent) {
         throw badRequest(
            "'columnsFrom' needs 'If-None-Match: *': a define never replaces a table.",
         );
      }
      if (idempotencyKey !== undefined) {
         throw badRequest(
            "'columnsFrom' takes no Idempotency-Key: a resend answers 412 TABLE_EXISTS.",
         );
      }
      await this.withTableLock(
         name,
         schema,
         table,
         async ({ pg, tag, assertLockHeld }) => {
            await this.requireCatalog(pg, name);
            await requireRecordedSchema(pg, name, schema);
            // On the lock's connection and by folded name, as a load finds its table.
            if (await liveTableExists(pg, name, schema, table)) {
               throw tableExistsRefusal(name, schema, table);
            }
            const owner = await this.schemaOwner(pg, name);
            try {
               await withStatementUsage(
                  {
                     environment: "",
                     connection: name,
                     catalog: name,
                     surface: "load",
                  },
                  () =>
                     defineStorageTable({
                        destinationName: name,
                        destinationConnection: this.connection(
                           name,
                           owner,
                           tag,
                        ),
                        schemaName: schema,
                        tableName: table,
                        ...definition,
                        assertLockHeld,
                     }),
               );
            } catch (error) {
               // Another define or load created it between the check and the commit.
               if (error instanceof ConflictError) {
                  throw tableExistsRefusal(name, schema, table);
               }
               if (schemaDroppedMeanwhile(error)) {
                  throw noSuchSchema(name, schema);
               }
               return this.failedUnderLock(
                  this.loadFailure(error),
                  error,
                  assertLockHeld,
               );
            }
         },
      );
      logger.info("Defined a table in a DuckLake catalog", {
         catalog: name,
         schema,
         table,
         objects: definition.objects.length,
      });
      return {
         table: await this.getTable(name, schema, table, { rowCount: 0 }),
         created: true,
      };
   }

   /**
    * Drops a table. A table that does not exist is not an error. A table in a
    * storage destination's build schema is refused, as a schema DELETE of it
    * is: Publisher built it, and may be serving it.
    */
   async deleteTable(
      name: string,
      schema: string,
      table: string,
   ): Promise<void> {
      refuseUnderSimulation("dropping a catalog table");
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      this.refuseDestinationSchema(name, schema);
      const owner = await this.withCatalogDatabase(async (pg) => {
         await this.requireCatalog(pg, name);
         return this.schemaOwner(pg, name);
      });
      try {
         await dropStorageTable({
            destinationName: name,
            destinationConnection: this.connection(name, owner),
            physicalTableName: `${schema}.${table}`,
            environmentPath: "",
         });
      } catch (error) {
         throw this.redacted(error);
      }
   }

   async listSnapshots(
      name: string,
      limit: number,
   ): Promise<CatalogSnapshot[]> {
      return this.withAttached(name, "read", async (s) =>
         (
            (await rows(
               s,
               `SELECT snapshot_id, snapshot_time, changes, author, commit_message FROM ${q(name)}.snapshots() ` +
                  `ORDER BY snapshot_id DESC LIMIT ${Math.max(1, Math.min(limit, 1000))}`,
            )) as {
               snapshot_id: unknown;
               snapshot_time: unknown;
               changes: unknown;
               author: unknown;
               commit_message: unknown;
            }[]
         ).map((r) => ({
            id: Number(r.snapshot_id),
            time: new Date(String(r.snapshot_time)).toISOString(),
            changes: (r.changes ?? {}) as Record<string, unknown>,
            author: r.author == null ? null : String(r.author),
            commitMessage:
               r.commit_message == null ? null : String(r.commit_message),
         })),
      );
   }

   /**
    * Expires the snapshots older than a date (an extract generation's aside),
    * or those listed that this server holds none of, never the latest either
    * way; then deletes the data files that have been retired for longer than
    * the catalog's file-deletion grace. Files this call retires are deleted by
    * a later call, once their grace has passed, so a reader still scanning one
    * is not cut off.
    */
   async deleteSnapshots(
      name: string,
      which: Date | { snapshotIds: readonly number[] },
   ): Promise<{
      snapshotsExpired: number;
      expired: number[];
      kept: KeptSnapshot[];
      filesDeleted: number;
   }> {
      refuseUnderSimulation("expiring a catalog's snapshots");
      attachableCatalogName(name, "catalog");
      const { owner, filesOlderThan } = await this.withCatalogDatabase(
         async (pg) => {
            await this.requireCatalog(pg, name);
            const settings = await this.metadata(pg, name);
            const grace =
               settings.delete_older_than ?? DEFAULT_FILE_DELETION_GRACE;
            // Postgres computes the cutoff, so any interval DuckLake records is
            // understood (`1 week 2 days`, `00:30:00`), not only the spellings
            // the API accepts on input.
            const cutoff = (await pg(
               `SELECT extract(epoch FROM now() - ${pgLiteral(grace)}::interval)::float8 AS t`,
            ).catch(() => {
               throw new CatalogAdminError(
                  409,
                  "CATALOG_SETTING_UNREADABLE",
                  `The catalog's file-deletion grace '${grace}' is not an interval; set it with PATCH.`,
               );
            })) as { t: unknown }[];
            return {
               owner: await this.schemaOwner(pg, name),
               filesOlderThan: new Date(Number(cutoff[0].t) * 1000),
            };
         },
      );
      try {
         const lake = this.connection(name, owner);
         // With no environment loaded, nothing here holds a snapshot.
         const holding: HoldingSnapshots = (fn) =>
            this.snapshotHolds ? this.snapshotHolds(lake, fn) : fn(new Map());
         const result = await cleanupStorageFiles({
            destinationName: name,
            destinationConnection: lake,
            filesOlderThan,
            ...(which instanceof Date
               ? { snapshotsOlderThan: which }
               : { snapshots: which.snapshotIds, holding }),
         });
         return {
            snapshotsExpired: result.expiredSnapshots,
            expired: result.expired,
            kept: result.kept,
            filesDeleted: result.deletedFiles,
         };
      } catch (error) {
         if (error instanceof SnapshotHoldersUnreadableError) {
            throw new CatalogAdminError(
               409,
               "SNAPSHOT_HOLDERS_UNREADABLE",
               error.message,
            );
         }
         throw this.redacted(error);
      }
   }

   /**
    * Runs `fn` holding catalog `name`'s create lock, in the catalog database so
    * every replica contends for the same one, on a connection of its own. A
    * create of the same name waits for it, up to {@link CREATE_WAIT_MILLIS},
    * and then finds the catalog; one still running past that is refused 409
    * `CATALOG_EXISTS`.
    */
   private async withCatalogCreateLock<T>(
      name: string,
      fn: (
         assertHeld: () => Promise<void>,
         execute: (
            text: string,
            values?: unknown[],
         ) => Promise<Record<string, unknown>[]>,
      ) => Promise<T>,
   ): Promise<T> {
      const wait = CREATE_WAIT_MILLIS;
      let lost = false;
      let client: Client;
      try {
         client = await connectPgClient(
            "The catalog database",
            this.config.catalogDatabase,
            () => {
               lost = true;
            },
            this.config.lockQueryTimeoutMillis,
         );
      } catch (error) {
         throw this.redacted(error);
      }
      // A session lock dies with its connection, so losing that connection
      // lets another create in: this one stops, and a retry finds whichever
      // catalog the other made.
      const gone = () =>
         new Error(
            `The lock on creating catalog '${name}' was lost; retry the create.`,
         );
      try {
         try {
            // On this connection only: lock_timeout bounds the wait, and a
            // role's own statement_timeout cannot cut it short.
            await client.query(
               `SET lock_timeout = ${wait}; SET statement_timeout = 0`,
            );
            await client.query({
               text: `SELECT pg_advisory_lock(${TABLE_LOCK_KEY})`,
               values: [catalogCreateLockName(name)],
               query_timeout: wait + ARRIVAL_READ_MARGIN_MILLIS,
            } as QueryConfig);
         } catch (error) {
            const code = (error as { code?: string }).code;
            if (code === "55P03" || code === "57014") {
               throw new CatalogAdminError(
                  409,
                  "CATALOG_EXISTS",
                  `Another create of DuckLake catalog '${name}' is still running.`,
               );
            }
            lost = true;
            logger.warn("Could not take a catalog's create lock", {
               catalog: name,
               code: errorCodeOf(error),
            });
            throw gone();
         }
         return await fn(
            async () => {
               if (lost) throw gone();
               try {
                  await client.query("SELECT 1");
               } catch {
                  lost = true;
                  throw gone();
               }
               if (lost) throw gone();
            },
            async (text, values) => {
               if (lost) throw gone();
               const result = await client.query(text, values);
               // A multi-statement query answers one result per statement.
               const last = Array.isArray(result) ? result.at(-1) : result;
               return (last?.rows ?? []) as Record<string, unknown>[];
            },
         );
      } finally {
         // Ending the session frees its lock. end() on a connection that
         // stopped answering never settles: its socket is destroyed instead.
         if (lost) destroyConnection(client);
         else await client.end().catch(() => destroyConnection(client));
      }
   }

   /**
    * Runs `fn` holding schema `schema`'s lock exclusive, in the catalog
    * database, on a connection of its own. Held by a table write (shared), it
    * is refused (503 `LOAD_BUSY`), never waited on.
    */
   private async withSchemaLock<T>(
      catalog: string,
      schema: string,
      fn: (assertHeld: () => Promise<void>) => Promise<T>,
   ): Promise<T> {
      const key = schemaLockName(catalog, schema);
      // The lock dies with its connection: losing it, or a query on it
      // getting no answer, is a lost lock.
      let lost = false;
      let client: Client;
      try {
         client = await connectPgClient(
            "The catalog database",
            this.config.catalogDatabase,
            () => {
               lost = true;
            },
            this.config.lockQueryTimeoutMillis,
         );
      } catch (error) {
         throw this.redacted(error);
      }
      const gone = () =>
         loadBusy(
            "lost",
            `The lock on schema '${schema}' was lost; retry the delete.`,
         );
      try {
         const taken = await client
            .query(`SELECT pg_try_advisory_lock(${TABLE_LOCK_KEY}) AS locked`, [
               key,
            ])
            .catch((error: unknown) => {
               lost = true;
               logger.warn("Could not take a schema's lock", {
                  schema: key,
                  code: errorCodeOf(error),
               });
               throw loadBusy(
                  "lost",
                  `The lock on schema '${schema}' could not be taken; retry the delete.`,
               );
            });
         if (taken.rows[0]?.locked !== true) {
            throw loadBusy(
               "lock",
               `A write to a table of schema '${schema}' is running; retry the delete once it finishes.`,
            );
         }
         return await fn(async () => {
            if (lost) throw gone();
            try {
               await client.query("SELECT 1");
            } catch {
               lost = true;
               throw gone();
            }
            if (lost) throw gone();
         });
      } finally {
         // Ending the session frees its lock. end() on a connection that
         // stopped answering never settles: its socket is destroyed instead.
         if (lost) destroyConnection(client);
         else await client.end().catch(() => destroyConnection(client));
      }
   }

   /**
    * Runs `fn` holding a Postgres advisory lock on the table, taken in the
    * catalog database so every replica contends for the same one. DuckLake
    * tracks commit conflicts per table and operation, not per key, so it cannot
    * stop two loads inserting the same new keys (see
    * ducklake_commit_conflict.integration.spec.ts). A held lock is refused (503
    * `LOAD_BUSY`), never waited on.
    *
    * With an `arrival`, the write is keyed and takes a second advisory lock
    * first, on the key, holding nothing: a duplicate key waits for the running
    * write (409 `LOAD_IN_PROGRESS` past the bound) instead of meeting its table
    * lock. Holding only that lock, `arrival.find` reads what the key
    * committed: a hit replays under the table's lock with no slot, a miss takes
    * a load slot, then the table's lock, and runs `fn`, and both locks are
    * released before the slot. Both locks live on the one connection, so losing
    * it loses both.
    */
   async withTableLock<T>(
      catalog: string,
      schema: string,
      table: string,
      fn: (lock: TableLock) => Promise<T>,
      arrival?: Arrival<T>,
   ): Promise<T> {
      const key = tableLockName(catalog, schema, table);
      const tag = `publisher-load:${short(sha256Hex(key), 16)}`;
      let lost = false;
      let locked = false;
      let client: Client;
      try {
         client = await connectPgClient(
            "The catalog database",
            this.config.catalogDatabase,
            () => {
               lost = true;
            },
            this.config.lockQueryTimeoutMillis,
         );
      } catch (error) {
         throw this.redacted(error);
      }
      const query = async (
         sql: string,
         values?: string[],
         readTimeoutMillis?: number,
      ) => {
         try {
            // node-pg reads a per-query `query_timeout`, which its types leave out.
            const result =
               readTimeoutMillis === undefined
                  ? await client.query(sql, values)
                  : await client.query({
                       text: sql,
                       values,
                       query_timeout: readTimeoutMillis,
                    } as QueryConfig);
            return result.rows;
         } catch (error) {
            // A query that gets no answer leaves the connection in doubt: it is dropped, not used again.
            if (/Query read timeout/i.test(errMessage(error))) lost = true;
            throw error;
         }
      };
      /** Blocks in Postgres until the key's lock is free, up to the arrival wait. */
      const arrive = async (keyDigest: string) => {
         const wait = this.config.arrivalWaitMillis ?? ARRIVAL_WAIT_MILLIS;
         // Hashed here, since the statement below cannot take a bind parameter and must carry no request text.
         const lockId = BigInt.asIntN(
            64,
            BigInt(`0x${short(sha256Hex(`arrive:${key}:${keyDigest}`), 16)}`),
         );
         try {
            // Both timeouts are session state: statement_timeout is lifted so a role's own cannot cut the wait, and the implicit transaction rolls both back on a failed wait.
            await query(
               `SET lock_timeout = ${wait}; SET statement_timeout = 0; SELECT pg_advisory_lock((${lockId})::bigint); RESET lock_timeout; RESET statement_timeout`,
               undefined,
               wait + ARRIVAL_READ_MARGIN_MILLIS,
            );
         } catch (error) {
            // A cancelled statement (57014) is the wait ending as lock_timeout does (55P03); it leaves the session usable, so the connection is not marked lost.
            const code = (error as { code?: string }).code;
            if (code === "55P03" || code === "57014") {
               throw loadInProgress(
                  "in_progress",
                  `Another send of this Idempotency-Key to '${schema}.${table}' is still running; resend it shortly and it replays that write.`,
               );
            }
            lost = true;
            logger.warn("Could not take a keyed write's arrival lock", {
               table: key,
               error: redactSecrets(errMessage(error), "operator"),
            });
            throw loadBusy(
               "lost",
               `The lock on '${key}' could not be taken; retry the write.`,
            );
         }
         locked = true;
      };
      const lockTable = async () => {
         // Both in one statement, the schema's shared: a schema DELETE holds
         // it exclusive across its CASCADE, so no table is written while that
         // drop runs, and neither waits on the other. A lock taken here when
         // the other is refused goes with the connection, which a refusal
         // ends.
         const taken = await query(
            `SELECT pg_try_advisory_lock_shared(${TABLE_LOCK_KEY}) AS schema_free, pg_try_advisory_lock(hashtextextended($2, 0)) AS locked`,
            [schemaLockName(catalog, schema), key],
         ).catch((error: unknown) => {
            lost = true;
            logger.warn("Could not take a table load lock", {
               table: key,
               error: errMessage(error),
            });
            throw loadBusy(
               "lost",
               `The lock on '${key}' could not be taken; retry the write.`,
            );
         });
         // Either one taken is released with the rest.
         if (taken[0]?.schema_free === true || taken[0]?.locked === true) {
            locked = true;
         }
         if (taken[0]?.schema_free !== true) {
            throw loadBusy(
               "lock",
               `Schema '${schema}' of catalog '${catalog}' is being deleted; retry the write once that finishes.`,
            );
         }
         if (taken[0]?.locked !== true) {
            throw loadBusy("lock", `A write to '${key}' is already running.`);
         }
      };
      let released = false;
      /** Frees both locks and the connection, once. */
      const release = async () => {
         if (released) return;
         released = true;
         try {
            if (locked && !lost) {
               await query("SELECT pg_advisory_unlock_all()").catch(() => {
                  lost = true;
               });
            }
         } finally {
            // end() on a connection that has stopped answering never settles: its socket is destroyed instead.
            if (lost) destroyConnection(client);
            else await client.end().catch(() => undefined);
         }
      };
      try {
         const lock: TableLock = {
            pg: async (sql) => {
               try {
                  return await query(sql);
               } catch (error) {
                  // A read cut off by the lock's connection dying is a lost lock.
                  if (!lost) throw error;
                  throw loadBusy(
                     "lost",
                     `The lock on '${key}' was lost; retry the write.`,
                  );
               }
            },
            pgAfterCommit: (sql) => query(sql),
            tag,
            fence: async () => {
               const gone = () =>
                  loadBusy(
                     "lost",
                     `The lock on '${key}' was lost; retry the write.`,
                  );
               if (lost) throw gone();
               try {
                  const answered = await query(
                     `SELECT pid::int AS pid, pg_terminate_backend(pid, ${FENCE_WAIT_MILLIS}) AS ended FROM pg_stat_activity ` +
                        "WHERE application_name = $1 AND datname = current_database() AND pid <> pg_backend_pid()",
                     [tag],
                  );
                  // false is a backend that outlived its wait, or one already gone: only pg_stat_activity tells which.
                  const refused = answered
                     .filter((row) => row.ended !== true)
                     .map((row) => Number(row.pid));
                  const stuck = refused.length
                     ? (
                          await query(
                             "SELECT pid::int AS pid FROM pg_stat_activity WHERE pid = ANY($1::int[])",
                             [`{${refused.join(",")}}`],
                          )
                       ).map((row) => Number(row.pid))
                     : [];
                  const ended = answered.length - refused.length;
                  if (ended > 0 || stuck.length > 0) {
                     logger.warn("Ended an earlier load's catalog connection", {
                        table: key,
                        ended,
                        stuck: stuck.length,
                     });
                  }
                  return { ended, stuck };
               } catch (error) {
                  // A query that got no answer has marked the lock lost.
                  if (lost) throw gone();
                  const code = (error as { code?: string }).code;
                  const requirement =
                     code === "42883"
                        ? "needs PostgreSQL 14 or later (pg_terminate_backend with a wait)"
                        : code === "42501"
                          ? "needs the lock's client and the DuckLake connection to log in as the same login role"
                          : undefined;
                  if (!requirement) throw error;
                  logger.error(`The load fence ${requirement}`, {
                     table: key,
                     code,
                  });
                  throw new Error(`The load fence ${requirement}.`, {
                     cause: error,
                  });
               }
            },
            assertLockHeld: async () => {
               try {
                  if (lost) throw new Error("connection lost");
                  await query("SELECT 1");
               } catch {
                  lost = true;
                  throw loadBusy(
                     "lost",
                     `The lock on '${key}' was lost; retry the write.`,
                  );
               }
            },
         };
         if (!arrival) {
            await lockTable();
            return await fn(lock);
         }
         await arrive(arrival.keyDigest);
         const found = await arrival.find(lock.pg);
         if ("replay" in found) {
            await lockTable();
            return await found.replay(lock);
         }
         return await this.withLoadSlot(async () => {
            try {
               await lockTable();
               return await fn({ ...lock, scanned: found.scanned });
            } finally {
               // Before the slot frees: a writer of this table queued on it already holds its connection, and would meet the lock.
               await release();
            }
         });
      } finally {
         await release();
      }
   }

   /**
    * Applies Parquet objects under the catalog's data path to a table by key
    * (see {@link mergeStorageTable}), creating the table when it does not
    * exist. See {@link admitted} for how it is let in: a slot, waited on, then
    * the table's lock for the whole load, which is refused (503 `LOAD_BUSY`),
    * not waited on, so neither order can deadlock.
    *
    * A load that committed has an id and its snapshot (`created`). An
    * `idempotencyKey` that an earlier load of this table with the same body
    * committed under replays that load, answered with no slot taken, and the
    * same key with another body is refused (409 `IDEMPOTENCY_KEY_REUSED`).
    */
   async loadTable(
      name: string,
      schema: string,
      table: string,
      body: unknown,
      idempotencyKey?: string,
   ): Promise<
      { load: Load; created: true } | { load: LoadNoOp; created: false }
   > {
      refuseUnderSimulation("loading a catalog table");
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      refuseReserved(schema, TABLE_SCHEMA_HINT);
      this.refuseDestinationSchema(name, schema);
      const request = loadRequest(body);
      const keyDigest = idempotencyKeyDigest(idempotencyKey);
      const record = {
         id: randomUUID(),
         table: foldedTableName(schema, table),
         ...(keyDigest ? { keyDigest } : {}),
         requestDigest: canonicalSha(request),
      };
      /** The load a key committed, replayed only for the request it answered. */
      const replayOf = (found: KeyedWrite) => {
         if (
            found.kind !== "load" ||
            found.stored.requestDigest !== record.requestDigest
         ) {
            throw keyReused();
         }
         const earlier = found.stored;
         return async (lock: TableLock) => {
            await this.confirmReplay(lock, name, schema, table, earlier.load);
            return { load: earlier.load, created: true as const };
         };
      };
      return this.admitted(
         name,
         schema,
         table,
         keyDigest ? { keyDigest, replayOf } : undefined,
         async (lock) => {
            const { pg, pgAfterCommit, assertLockHeld, fence, tag } = lock;
            const { owner: marked } = await readLiveTable(
               pg,
               name,
               schema,
               table,
            );
            if (marked !== undefined) {
               throw tableOwnedElsewhere(schema, table, marked);
            }
            const destinationConnection = this.connection(
               name,
               await this.schemaOwner(pg, name),
               tag,
            );
            const target = {
               destinationName: name,
               destinationConnection,
               schemaName: schema,
               tableName: table,
            };
            const checkFiles = (
               fromSnapshot: number,
               throughSnapshot?: number,
            ) =>
               checkCommittedFiles(
                  pgAfterCommit,
                  target,
                  fromSnapshot,
                  throughSnapshot,
               );
            const readBack = (above: number) =>
               readLoads(pgAfterCommit, name, schema, table, {
                  id: record.id,
                  above,
                  limit: 1,
               });
            const unconfirmed = (why: string) =>
               logger.warn("A load's commit outcome could not be confirmed", {
                  catalog: name,
                  schema,
                  table,
                  id: record.id,
                  why: redactSecrets(why, "operator"),
               });
            const confirmed = () => outcomeFinal(fence, unconfirmed);
            /** What a failed merge answers when its commit or flush may have gone through: the load by what committed, else the failure itself. */
            const settle = async (
               error: unknown,
            ): Promise<{ outcome: LoadOutcome; stored?: StoredLoad }> => {
               if (error instanceof CommitOutcomeUnknownError) {
                  const found = await landedInDoubt(
                     error,
                     fence,
                     unconfirmed,
                     async (above) => (await readBack(above))[0],
                  );
                  if ((await checkFiles(error.fromSnapshot)) === "missing") {
                     throw loadFilesLost(found.load, error);
                  }
                  await flushCommittedLoad({ ...target, assertLockHeld });
                  logger.warn("A load's commit had committed", {
                     catalog: name,
                     schema,
                     table,
                     id: record.id,
                     snapshotId: found.load.snapshotId,
                  });
                  return {
                     outcome: {
                        result: found.load,
                        committedAfter: error.fromSnapshot,
                     },
                     stored: found,
                  };
               }
               if (error instanceof FlushOutcomeUnknownError) {
                  // A flush that failed leaves rows inlined: the caller's retry (a keyed replay) flushes them, so only lost files change the answer.
                  const failed = () =>
                     error.outcome?.committedAfter === undefined
                        ? new PostApplyError(error.cause)
                        : new CommittedLoadError(error.cause);
                  if (
                     !(await flushLostFiles(
                        error,
                        confirmed,
                        checkFiles,
                        unconfirmed,
                     ))
                  ) {
                     throw failed();
                  }
                  const [found] =
                     error.outcome?.committedAfter === undefined
                        ? []
                        : await readBack(error.outcome.committedAfter).catch(
                             () => [],
                          );
                  throw loadFilesLost(
                     found?.load,
                     error,
                     true,
                     error.fromSnapshot,
                  );
               }
               throw error;
            };
            let applied: { outcome: LoadOutcome; stored?: StoredLoad };
            try {
               const defined = await readDefinedTable(pg, name, schema, table);
               applied = await withStatementUsage(
                  {
                     environment: "",
                     connection: name,
                     catalog: name,
                     surface: "load",
                  },
                  async () => {
                     try {
                        return {
                           outcome: await mergeStorageTable({
                              ...request,
                              ...target,
                              record,
                              defined,
                              assertLockHeld,
                           }),
                        };
                     } catch (error) {
                        return await settle(error);
                     }
                  },
                  (r) =>
                     r.outcome.result.rowsInserted +
                     r.outcome.result.rowsReplaced,
               );
            } catch (error) {
               return this.failedUnderLock(
                  this.loadFailure(
                     error,
                     request.key.length > 0,
                     request.objects,
                  ),
                  error,
                  assertLockHeld,
               );
            }
            const { result, committedAfter } = applied.outcome;
            logger.info("Loaded rows into a DuckLake table", {
               catalog: name,
               schema,
               table,
               mode: request.mode,
               objects: request.objects.length,
               rowsInserted: result.rowsInserted,
               rowsReplaced: result.rowsReplaced,
               rowsDeleted: result.rowsDeleted,
            });
            if (committedAfter === undefined) {
               return {
                  load: { mode: request.mode, ...result },
                  created: false,
               };
            }
            const unread = (cause?: unknown) =>
               new Error(
                  `Load ${record.id} committed, but its record could not be read back; ${
                     keyDigest
                        ? "retrying with the same Idempotency-Key replays it"
                        : "a retry runs the load again"
                  }.`,
                  { cause },
               );
            if (applied.stored) {
               return { load: applied.stored.load, created: true };
            }
            const [stored] = await readBack(committedAfter).catch(
               (error: unknown) => {
                  throw unread(error);
               },
            );
            if (!stored) throw unread();
            return { load: stored.load, created: true };
         },
      );
   }

   /** One load of a table, by the id its create answered. */
   async getLoad(
      name: string,
      schema: string,
      table: string,
      id: string,
   ): Promise<LoadRead> {
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      const wanted = id.toLowerCase();
      const [stored] = await this.withCatalogDatabase(async (pg) => {
         await this.requireCatalog(pg, name);
         return LOAD_ID.test(wanted)
            ? readLoads(pg, name, schema, table, { id: wanted, limit: 1 })
            : [];
      });
      if (!stored) {
         throw new CatalogAdminError(
            404,
            "LOAD_NOT_FOUND",
            `No load '${id}' of table '${schema}.${table}' in catalog '${name}', or its snapshot has been expired.`,
         );
      }
      return withAuthor(stored);
   }

   /**
    * A table's loads, newest first, `limit` at a time. `after` is the
    * `nextCursor` of the page before. A table dropped and created again under
    * its name shares one history.
    */
   async listLoads(
      name: string,
      schema: string,
      table: string,
      limit: number,
      after?: string,
   ): Promise<{ items: LoadRead[]; nextCursor?: string }> {
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      const below = after === undefined ? undefined : decodeCursor(after);
      const size = Math.max(1, Math.min(limit, 1000));
      const found = await this.withCatalogDatabase(async (pg) => {
         await this.requireCatalog(pg, name);
         return readLoadRows(pg, name, schema, table, {
            below,
            limit: size + 1,
         });
      });
      // The page is the window's rows, whether or not each held a load, so a skipped record cannot end the pages early.
      const page = found.slice(0, size);
      return {
         items: page.flatMap((r) => (r.stored ? [withAuthor(r.stored)] : [])),
         ...(found.length > size
            ? { nextCursor: encodeCursor(page[page.length - 1].snapshotId) }
            : {}),
      };
   }

   /**
    * Compacts a table's files (see {@link compactStorageTable}). It changes no
    * row and is safe to repeat, so it takes no `Idempotency-Key` and no arrival
    * lock, but it is let in as an unkeyed load is (see {@link admitted}), so it
    * never races one. A commit in doubt whose files are gone is 424
    * `LOAD_FILES_LOST`. `main` is allowed, as for a table PUT or DELETE.
    */
   async compactTable(
      name: string,
      schema: string,
      table: string,
      body: unknown,
   ): Promise<CompactionRead> {
      refuseUnderSimulation("compacting a catalog table");
      attachableCatalogName(name, "catalog");
      identifier(schema, "schema");
      identifier(table, "table");
      if (body && Object.keys(body).length > 0) {
         throw badRequest("The request takes no body.");
      }
      // A compaction changes no row, so a sync's schema is allowed.
      this.refuseDestinationSchema(name, schema, { syncs: false });
      return this.admitted(name, schema, table, undefined, async (lock) => {
         const { pg, pgAfterCommit, assertLockHeld, fence, tag } = lock;
         if (!(await liveTableExists(pg, name, schema, table))) {
            throw noSuchTable(name, schema, table);
         }
         const target = {
            destinationName: name,
            destinationConnection: this.connection(
               name,
               await this.schemaOwner(pg, name),
               tag,
            ),
            schemaName: schema,
            tableName: table,
         };
         const unconfirmed = (why: string) =>
            logger.warn(
               "A compaction's commit outcome could not be confirmed",
               {
                  catalog: name,
                  schema,
                  table,
                  why: redactSecrets(why, "operator"),
               },
            );
         /** A commit or flush in doubt answers 424 when its files are gone; otherwise the failure itself. */
         const settle = async (error: unknown): Promise<never> => {
            if (error instanceof FlushOutcomeUnknownError) {
               // The flush is the compaction's first step: nothing else is in doubt, so the failure itself maps as any other (a memory failure is a 422).
               if (
                  await flushLostFiles(
                     error,
                     () => outcomeFinal(fence, unconfirmed),
                     (from) => checkCommittedFiles(pgAfterCommit, target, from),
                     unconfirmed,
                  )
               ) {
                  throw loadFilesLost(
                     undefined,
                     error,
                     false,
                     error.fromSnapshot,
                  );
               }
               throw error.cause;
            }
            if (error instanceof CommitOutcomeUnknownError) {
               const snapshotId = await landedInDoubt(
                  error,
                  fence,
                  unconfirmed,
                  (above) =>
                     readCompaction(pgAfterCommit, name, schema, table, above),
               );
               if (
                  (await checkCommittedFiles(
                     pgAfterCommit,
                     target,
                     error.fromSnapshot,
                  )) === "missing"
               ) {
                  throw loadFilesLost({ snapshotId }, error, false);
               }
            }
            throw error;
         };
         // Under the lock, every snapshot above this carrying the table's compaction message is this call's.
         const snapshotBefore = await readSnapshotHorizon(pg, name);
         let done: CompactionResult;
         try {
            done = await withStatementUsage(
               {
                  environment: "",
                  connection: name,
                  catalog: name,
                  surface: "load",
               },
               () =>
                  compactStorageTable({ ...target, assertLockHeld }).catch(
                     settle,
                  ),
            );
         } catch (error) {
            return this.failedUnderLock(
               this.loadFailure(
                  error,
                  false,
                  [],
                  "Compact the table more often, before so many files pile up",
                  false,
               ),
               error,
               assertLockHeld,
            );
         }
         const snapshotIds = await readCompactions(
            pgAfterCommit,
            name,
            schema,
            table,
            snapshotBefore,
            "ASC",
         );
         logger.info("Compacted a DuckLake table", {
            catalog: name,
            schema,
            table,
            ...done,
            snapshotIds,
         });
         return { ...done, snapshotIds };
      });
   }

   // ---- internals ----

   /** A load's failure as an admin refusal: DuckLake's commit conflict, or a table another request created first, as a 409; a memory or spill failure before the commit as a 422; the load's own 422s come through {@link redacted}. */
   private loadFailure(
      error: unknown,
      keyed = false,
      objects: readonly string[] = [],
      advice = keyed
         ? "Split the load's objects across loads"
         : "Give the load a key, split its objects across loads",
      takesKey = true,
   ): unknown {
      const mapped = this.redacted(error);
      // Past the apply, a 409 or 422 with this load's advice would mislead: the rows are written, or the flush after a no-op is sized by earlier loads.
      if (error instanceof PostApplyError) return mapped;
      if (tableFileMissing(error, objects))
         return loadFilesLost(undefined, error, takesKey);
      if (
         mapped instanceof Error &&
         !(mapped instanceof CatalogAdminError) &&
         /Transaction conflict|Table with name .* already exists/i.test(
            mapped.message,
         )
      ) {
         return new CatalogAdminError(409, "LOAD_CONFLICT", mapped.message);
      }
      // A schema dropped before the load's transaction began fails at DuckDB's bind; once begun, it is the conflict above.
      if (
         mapped instanceof Error &&
         !(mapped instanceof CatalogAdminError) &&
         /Schema ".*" not found in DuckLakeCatalog/.test(mapped.message)
      ) {
         return new CatalogAdminError(
            404,
            "SCHEMA_NOT_FOUND",
            "The schema was dropped before the write began.",
         );
      }
      return this.tooLarge(mapped, advice) ?? mapped;
   }

   /** Throws `failure`, a {@link loadFailure} of `error`, after confirming the lock: a session the next write's fence ended fails as its connection does, and only the lock says why. */
   private async failedUnderLock(
      failure: unknown,
      error: unknown,
      assertLockHeld: () => Promise<void>,
   ): Promise<never> {
      if (
         failure instanceof Error &&
         !(failure instanceof CatalogAdminError) &&
         !(error instanceof PostApplyError) &&
         !(error instanceof CommitOutcomeUnknownError)
      ) {
         await assertLockHeld();
      }
      throw failure;
   }

   /** A write that outgrew the session's memory or spill cap as a 422 with `advice`; a full disk stays a 500, and `redacted()` leaves it so for the reads that share it. */
   private tooLarge(mapped: unknown, advice: string): CatalogAdminError | null {
      if (
         !(mapped instanceof Error) ||
         mapped instanceof CatalogAdminError ||
         !isDuckDBOutOfMemory(mapped.message)
      ) {
         return null;
      }
      // DuckDB goes on to advise PRAGMA and SET statements a caller cannot run.
      const said = mapped.message.split("\n")[0].replace(/\.$/, "");
      return new CatalogAdminError(
         422,
         "LOAD_TOO_LARGE",
         `The write exceeded the session's memory or spill limit (${said}). ${advice}, or raise admin.memoryLimit (and duckdb.memoryLimit when it is lower) or admin.maxTempDirectorySize.`,
      );
   }

   /**
    * Lets a heavy write in. A keyed one waits at its key, reads what the key
    * committed and replays it, fenced, with no slot; a miss takes a slot on the lock's
    * connection (see {@link withTableLock}). An unkeyed one takes the slot
    * first, so a busy slot opens no connection to the catalog database. Either
    * way `fn` runs under the table's lock after the fence, once the key has been
    * read again above what the early read saw. A write safe to repeat takes no
    * `keyed`, and is let in as an unkeyed one is.
    */
   private admitted<T>(
      name: string,
      schema: string,
      table: string,
      keyed: Keyed<T> | undefined,
      fn: (lock: TableLock) => Promise<T>,
   ): Promise<T> {
      const keyDigest = keyed?.keyDigest;
      // An earlier write's backend may still be committing: end it before anything is read or flushed.
      const fenced = async (lock: TableLock) => {
         if ((await lock.fence()).stuck.length > 0) {
            throw predecessorStuck(keyDigest);
         }
      };
      const admit = async (lock: TableLock) => {
         await fenced(lock);
         await this.requireCatalog(lock.pg, name);
         await requireRecordedSchema(lock.pg, name, schema);
         // A send whose reply was lost can commit after the early read: the fence made it final, so a read above that read finds it.
         const found = keyed
            ? await readKeyedWrite(
                 lock.pg,
                 name,
                 schema,
                 table,
                 keyed.keyDigest,
                 lock.scanned,
              )
            : undefined;
         return keyed && found ? keyed.replayOf(found)(lock) : fn(lock);
      };
      if (!keyed) {
         return this.withLoadSlot(() =>
            this.withTableLock(name, schema, table, admit),
         );
      }
      const { replayOf } = keyed;
      return this.withTableLock(name, schema, table, admit, {
         keyDigest: keyed.keyDigest,
         find: async (pg) => {
            await this.requireCatalog(pg, name);
            await requireRecordedSchema(pg, name, schema);
            const scanned = await readSnapshotHorizon(pg, name);
            const found = await readKeyedWrite(
               pg,
               name,
               schema,
               table,
               keyed.keyDigest,
            );
            if (!found) return { scanned };
            // Refuses a reused key here, before the table's lock, so a busy table never turns it into a retryable 503.
            const replay = replayOf(found);
            return {
               replay: async (lock: TableLock) => {
                  await fenced(lock);
                  return replay(lock);
               },
            };
         },
      });
   }

   /** What a replay of a committed write confirms under the table's lock: its files are still in storage, and its flush is finished. */
   private async confirmReplay(
      lock: TableLock,
      name: string,
      schema: string,
      table: string,
      committed: {
         id?: string;
         snapshotId: number;
         what?: "copy";
         created?: boolean;
      },
   ): Promise<void> {
      const { snapshotId } = committed;
      const target = {
         destinationName: name,
         destinationConnection: this.connection(
            name,
            await this.schemaOwner(lock.pg, name),
            lock.tag,
         ),
         schemaName: schema,
         tableName: table,
      };
      try {
         // Bounded at the next load or compaction, so a later write's missing files never name this one or a restore from before it.
         const [next] = await readLoads(lock.pg, name, schema, table, {
            above: snapshotId,
            oldestFirst: true,
            limit: 1,
         });
         const compaction = await readCompaction(
            lock.pg,
            name,
            schema,
            table,
            snapshotId,
            true,
         );
         const ends = [next?.load.snapshotId, compaction].filter(
            (id) => id !== undefined,
         );
         // The snapshot before the write's is the floor of the file ids it wrote.
         const files = await checkCommittedFiles(
            lock.pgAfterCommit,
            target,
            Math.max(0, snapshotId - 1),
            ends.length > 0 ? Math.min(...ends) - 1 : undefined,
         );
         if (files === "missing") throw loadFilesLost(committed);
         // A compaction takes some or all of a write's files into its own, which are checked from its snapshot to the next load's.
         if (compaction !== undefined) {
            const [after] =
               next && compaction < next.load.snapshotId
                  ? [next]
                  : await readLoads(lock.pg, name, schema, table, {
                       above: compaction,
                       oldestFirst: true,
                       limit: 1,
                    });
            if (
               (await checkCommittedFiles(
                  lock.pgAfterCommit,
                  target,
                  compaction - 1,
                  after ? after.load.snapshotId - 1 : undefined,
               )) === "missing"
            ) {
               throw loadFilesLost({ snapshotId: compaction });
            }
         }
         await flushCommittedLoad({
            ...target,
            assertLockHeld: lock.assertLockHeld,
         });
      } catch (error) {
         throw this.loadFailure(error);
      }
   }

   /** A sync's schema is the one its landed tables are to go in, so an admin write there is refused, in memory, from the environments' configured syncs. */
   private refuseSyncSchema(catalog: string, schema: string): void {
      const lake = this.connection(catalog, undefined);
      for (const environment of this.environments?.getLoadedEnvironments() ??
         []) {
         if (environment.syncSchemasIn(lake).includes(schema.toLowerCase())) {
            throw new CatalogAdminError(
               409,
               "SCHEMA_IS_DESTINATION",
               `'${schema}' is a sync's schema: environment '${environment.getEnvironmentName()}' declares a sync of that name, whose tables land there, so tables you write belong in another schema, created with PUT /catalogs/{catalog}/schemas/{schema}.`,
            );
         }
      }
   }

   /** A person's table in a destination's build schema would feed the incompatible-table rebuild and be served as the build's, and dropping the schema would remove every build table. */
   private refuseDestinationSchema(
      catalog: string,
      schema: string,
      { syncs = true }: { syncs?: boolean } = {},
   ): void {
      if (syncs) this.refuseSyncSchema(catalog, schema);
      const lake = this.connection(catalog, undefined);
      for (const environment of this.environments?.getLoadedEnvironments() ??
         []) {
         const built = destinationOverlaps(
            [lake],
            environment.listStorageDestinations(),
         ).find(
            (o) =>
               o.sameCatalog && o.schema.toLowerCase() === schema.toLowerCase(),
         );
         if (built) {
            throw new CatalogAdminError(
               409,
               "SCHEMA_IS_DESTINATION",
               `'${schema}' is built by Publisher: storage destination '${built.destination}' of environment '${environment.getEnvironmentName()}' materializes into it, so tables you write belong in another schema, created with PUT /catalogs/{catalog}/schemas/{schema}.`,
            );
         }
      }
   }

   /** The catalog as a DuckLake config with no data path: its recorded one is used. */
   private ducklake(
      name: string,
      owner: string | undefined,
      dataPath?: string,
      applicationName = "publisher-admin",
   ): components["schemas"]["DucklakeConnection"] {
      return {
         catalog: {
            postgresConnection: {
               connectionString: connectionStringWithApplicationName(
                  connectionStringAsRole(this.config.catalogDatabase, owner),
                  applicationName,
               ),
            },
            metadataSchema: name,
         },
         ...(this.config.storage || dataPath
            ? {
                 storage: {
                    ...(this.config.storage ?? {}),
                    ...(dataPath ? { bucketUrl: dataPath } : {}),
                 },
              }
            : {}),
      } as components["schemas"]["DucklakeConnection"];
   }

   private connection(
      name: string,
      owner: string | undefined,
      applicationName?: string,
   ): ApiConnection {
      return {
         name,
         type: "ducklake",
         ducklakeConnection: this.ducklake(
            name,
            owner,
            undefined,
            applicationName,
         ),
      } as ApiConnection;
   }

   /** Attaches a catalog on a transient session, as its owner, for one operation. */
   private async withAttached<T>(
      name: string,
      mode: "read" | "write",
      fn: (session: IsolatedSessionConnection) => Promise<T>,
   ): Promise<T> {
      attachableCatalogName(name, "catalog");
      const owner = await this.withCatalogDatabase(async (pg) => {
         await this.requireCatalog(pg, name);
         return this.schemaOwner(pg, name);
      });
      const { session, dispose, workDir } = createIsolatedBuildSession(
         `admin_${mode}_${name}`,
      );
      try {
         await applySessionResourceLimits(session, { tempDirectory: workDir });
         const cfg = this.ducklake(name, owner);
         if (mode === "read") {
            await attachDuckLakeReadOnly(session, name, cfg);
         } else {
            await attachDuckLakeReadWrite(session, name, cfg);
         }
         return await fn(session);
      } catch (error) {
         throw this.redacted(error);
      } finally {
         await dispose();
      }
   }

   /** Runs `fn` against the catalog database itself, through DuckDB's postgres scanner. */
   private async withCatalogDatabase<T>(
      fn: (
         pg: (sql: string) => Promise<Record<string, unknown>[]>,
      ) => Promise<T>,
   ): Promise<T> {
      const { session, dispose, workDir } =
         createIsolatedBuildSession("admin_catalogs");
      try {
         await applySessionResourceLimits(session, { tempDirectory: workDir });
         await session.runSQL("INSTALL postgres; LOAD postgres;");
         const { path, secret } = await createPgAttachSecret(
            session,
            "admin_pg",
            this.config.catalogDatabase,
         );
         await session.runSQL(
            `ATTACH '${escapeSQL(path)}' AS admin_pg (TYPE postgres, READ_ONLY${secret ? `, SECRET ${secret}` : ""})`,
         );
         // One session of the catalog database (docs/database-sessions.md §3).
         await capPostgresAttachPool(session, "admin_pg", 1);
         return await fn((sql) =>
            rows(
               session,
               `SELECT * FROM postgres_query('admin_pg', '${escapeSQL(sql)}')`,
            ),
         );
      } catch (error) {
         throw this.redacted(error);
      } finally {
         await dispose();
      }
   }

   private async schemaExists(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<boolean> {
      const found = await pg(
         `SELECT 1 FROM pg_namespace WHERE nspname = '${escapeSQL(name)}'`,
      );
      return found.length > 0;
   }

   private async catalogExists(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<boolean> {
      const found = await pg(
         "SELECT 1 FROM information_schema.tables WHERE table_name = 'ducklake_metadata' " +
            `AND table_schema = '${escapeSQL(name)}'`,
      );
      return found.length > 0;
   }

   private async requireCatalog(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<void> {
      attachableCatalogName(name, "catalog");
      if (!(await this.catalogExists(pg, name))) throw notFound(name);
   }

   /**
    * The role a session should act as: the schema's owner when that is not the
    * configured role itself. Undefined when the schema does not exist yet (a
    * create makes it, owned by the configured role) or is already ours.
    */
   private async schemaOwner(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<string | undefined> {
      const found = (await pg(
         "SELECT pg_get_userbyid(nspowner) AS owner, current_user AS me " +
            `FROM pg_namespace WHERE nspname = '${escapeSQL(name)}'`,
      )) as { owner: string; me: string }[];
      const row = found[0];
      if (!row || row.owner === row.me) return undefined;
      return row.owner;
   }

   private async metadata(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<Record<string, string>> {
      const found = (await pg(
         `SELECT key, value FROM ${pgIdent(name)}.ducklake_metadata WHERE scope IS NULL`,
      )) as { key: string; value: string }[];
      return Object.fromEntries(found.map((r) => [r.key, String(r.value)]));
   }

   /**
    * What a catalog records, and the bytes it holds: every data and delete file
    * it records, live or retired but not yet deleted, plus rows inlined in the
    * catalog database.
    */
   private async describe(
      pg: (sql: string) => Promise<Record<string, unknown>[]>,
      name: string,
   ): Promise<Catalog> {
      const settings = await this.metadata(pg, name);
      const schema = pgIdent(name);
      const sized = (await pg(
         `SELECT (SELECT COALESCE(SUM(file_size_bytes), 0) FROM ${schema}.ducklake_data_file) + ` +
            `(SELECT COALESCE(SUM(file_size_bytes), 0) FROM ${schema}.ducklake_delete_file) AS files`,
      )) as { files: unknown }[];
      let inlined = 0;
      try {
         const tables = (await pg(
            `SELECT table_name FROM ${schema}.ducklake_inlined_data_tables`,
         )) as { table_name: string }[];
         for (const { table_name } of tables) {
            const size = (await pg(
               `SELECT pg_total_relation_size(${pgLiteral(`${pgIdent(name)}.${pgIdent(table_name)}`)}) AS n`,
            )) as { n: unknown }[];
            inlined += Number(size[0]?.n ?? 0);
         }
      } catch {
         // A catalog format without inlined-data tables holds no inlined bytes.
      }
      const limit = settings.data_inlining_row_limit;
      return {
         name,
         dataPath: settings.data_path ?? "",
         encrypted: settings.encrypted === "true",
         formatVersion: settings.version ?? "",
         ...(limit !== undefined
            ? { dataInliningRowLimit: Number(limit) }
            : {}),
         ...(settings.delete_older_than !== undefined
            ? { fileDeletionGrace: settings.delete_older_than }
            : {}),
         sizeBytes: Number(sized[0]?.files ?? 0) + inlined,
      };
   }

   /** An error whose message may echo the catalog database's connection string. */
   private redacted(error: unknown): unknown {
      if (error instanceof CatalogAdminError) return error;
      const message = error instanceof Error ? error.message : String(error);
      const safe = redactSecrets(message, "operator");
      if (error instanceof LoadRefusalError) {
         return new CatalogAdminError(422, error.reason, safe, error.detail);
      }
      if (
         /Existing DuckLake at metadata catalog .* does not exist/i.test(safe)
      ) {
         return new CatalogAdminError(404, "CATALOG_NOT_FOUND", safe);
      }
      if (/must sit under the catalog's data path/.test(safe)) {
         return new CatalogAdminError(400, "OBJECT_OUTSIDE_DATA_PATH", safe);
      }
      // A request the load path refused (a reader option it cannot use): a 400 with a reason, like every other admin refusal.
      if (error instanceof BadRequestError) {
         return new CatalogAdminError(400, "INVALID_REQUEST", safe);
      }
      if (error instanceof Error && error.message !== safe) {
         const copy = new Error(safe);
         copy.name = error.name;
         return copy;
      }
      return error;
   }
}

async function rows(
   session: DuckDBConnection,
   sql: string,
): Promise<Record<string, unknown>[]> {
   const result = (await runSQLBounded(session, sql)) as unknown;
   if (Array.isArray(result)) return result as Record<string, unknown>[];
   return ((result as { rows?: unknown[] })?.rows ?? []) as Record<
      string,
      unknown
   >[];
}

const q = (name: string) => quoteIdentifier(name, "duckdb");

/** A table write's source, validated: one object under the catalog's data path. */
interface TableSource {
   uri: string;
   format: LoadFormat;
   options: LoadOptions;
}

function tableSource(value: unknown): TableSource {
   const source = value as Record<string, unknown> | undefined;
   if (!source || typeof source !== "object") {
      throw badRequest("'source' is required.");
   }
   onlyKeys(source, ["uri", "format", "options"]);
   if (typeof source.uri !== "string") {
      throw badRequest("'source.uri' is required.");
   }
   if (!["csv", "parquet", "xlsx", "json"].includes(String(source.format))) {
      throw badRequest("'source.format' must be csv, parquet, xlsx or json.");
   }
   const options = (source.options ?? {}) as LoadOptions;
   for (const key of Object.keys(options)) {
      if (!["header", "delimiter", "sheet", "skip"].includes(key)) {
         throw badRequest(`Unknown reader option '${key}'.`);
      }
   }
   return {
      uri: source.uri,
      format: source.format as LoadFormat,
      options,
   };
}

const tableExistsRefusal = (catalog: string, schema: string, table: string) =>
   new CatalogAdminError(
      412,
      "TABLE_EXISTS",
      `Table '${schema}.${table}' already exists in catalog '${catalog}'.`,
   );

/** A replace that names an existing table in another letter case: the write would rename it, so it is refused, as a package name that differs only in case is. */
const tableNameCaseConflict = (
   catalog: string,
   schema: string,
   table: string,
   storedName: string,
) =>
   new CatalogAdminError(
      409,
      "TABLE_NAME_CASE_CONFLICT",
      `Table '${schema}.${table}' differs only in letter case from table '${schema}.${storedName}' in catalog '${catalog}', which a replace would rename. Name it '${storedName}' to replace it.`,
      { storedName },
   );

/** What a table PUT's body asks for: a copy of one object, or the definition of an empty table. */
type TableWrite = { source: TableSource } | { columnsFrom: TableDefinition };

/** The columns of a table a define creates, from the footers of `objects`; `key` is checked as a load's is. */
interface TableDefinition {
   key: string[];
   objects: string[];
}

function tableWrite(value: unknown): TableWrite {
   const body = value as Record<string, unknown> | undefined;
   if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw badRequest("The request body must be a JSON object.");
   }
   onlyKeys(body, ["source", "columnsFrom"], "");
   if ((body.source === undefined) === (body.columnsFrom === undefined)) {
      throw badRequest(
         "The body takes exactly one of 'source' and 'columnsFrom'.",
      );
   }
   return body.columnsFrom === undefined
      ? { source: tableSource(body.source) }
      : { columnsFrom: tableDefinition(body.columnsFrom) };
}

function tableDefinition(value: unknown): TableDefinition {
   const definition = value as Record<string, unknown> | undefined;
   if (
      !definition ||
      typeof definition !== "object" ||
      Array.isArray(definition)
   ) {
      throw badRequest("'columnsFrom' must be an object.");
   }
   onlyKeys(definition, ["objects", "key"], "columnsFrom.");
   return {
      key: loadKey(definition.key),
      objects: loadObjects(definition.objects),
   };
}

/** An object may carry only its own shape's keys, as the spec's `additionalProperties: false` says; `prefix` is the path the refusal names them under. */
function onlyKeys(
   source: Record<string, unknown>,
   allowed: string[],
   prefix = "source.",
): void {
   for (const key of Object.keys(source)) {
      if (!allowed.includes(key)) {
         throw badRequest(`Unknown key '${prefix}${key}'.`);
      }
   }
}

const MAX_COMMIT_MESSAGE = 1024;
const MAX_AUTHOR = 255;
/** Key and cursor columns are lowercase identifiers; the load matches them to the objects' columns by name, ignoring case. */
const LOAD_COLUMN = /^[a-z_][a-z0-9_]*$/;
const MAX_LOAD_OBJECTS = 1000;
const MAX_LOAD_KEYS = 16;
const MAX_SCOPE_VALUES = 1000;

interface LoadRequest {
   commitMessage?: string;
   mode: "merge" | "replace";
   /** Empty for a keyless replace. */
   key: string[];
   objects: string[];
   cursor?: string;
   maxDeletedRows?: number;
   /** A merge only. */
   maxReplacedRows?: number;
   missingColumns?: "write_null" | "refuse";
   /** A keyed replace only. */
   scope?: { column: string; values: string[] };
   author?: string;
}

/** A load's request body, validated: every key allowed, each optional field checked and left absent when omitted, since a default hashed into the request would make a retry from before the field existed a different request. */
function loadRequest(value: unknown): LoadRequest {
   const body = value as Record<string, unknown> | undefined;
   if (!body || typeof body !== "object" || Array.isArray(body)) {
      throw badRequest("The request body must be a JSON object.");
   }
   onlyKeys(
      body,
      [
         "commitMessage",
         "mode",
         "key",
         "objects",
         "cursor",
         "maxDeletedRows",
         "maxReplacedRows",
         "missingColumns",
         "scope",
         "author",
      ],
      "",
   );
   const { commitMessage, mode, cursor, maxDeletedRows, maxReplacedRows } =
      body;
   const message =
      commitMessage === undefined
         ? undefined
         : loadText(commitMessage, "commitMessage", MAX_COMMIT_MESSAGE);
   const author =
      body.author === undefined
         ? undefined
         : loadText(body.author, "author", MAX_AUTHOR);
   if (mode !== "merge" && mode !== "replace") {
      throw badRequest("'mode' must be 'merge' or 'replace'.");
   }
   const key = loadKey(body.key);
   if (mode === "merge" && key.length === 0) {
      throw badRequest("A merge needs a 'key'.");
   }
   optionalLimit(maxDeletedRows, "maxDeletedRows");
   if (maxReplacedRows !== undefined && mode === "replace") {
      throw badRequest("'maxReplacedRows' applies only to a merge.");
   }
   optionalLimit(maxReplacedRows, "maxReplacedRows");
   const { missingColumns } = body;
   if (
      missingColumns !== undefined &&
      missingColumns !== "write_null" &&
      missingColumns !== "refuse"
   ) {
      throw badRequest("'missingColumns' must be 'write_null' or 'refuse'.");
   }
   if (
      cursor !== undefined &&
      (typeof cursor !== "string" || !LOAD_COLUMN.test(cursor))
   ) {
      throw badRequest(
         "'cursor' must be a lowercase column name ([a-z_][a-z0-9_]*).",
      );
   }
   const scope = body.scope === undefined ? undefined : loadScope(body.scope);
   if (scope && (mode !== "replace" || key.length === 0)) {
      throw badRequest("'scope' applies only to a keyed replace.");
   }
   const objects = loadObjects(body.objects);
   return {
      ...(message !== undefined ? { commitMessage: message } : {}),
      mode,
      key,
      objects,
      ...(cursor !== undefined ? { cursor: cursor as string } : {}),
      ...(maxDeletedRows !== undefined
         ? { maxDeletedRows: maxDeletedRows as number }
         : {}),
      ...(maxReplacedRows !== undefined
         ? { maxReplacedRows: maxReplacedRows as number }
         : {}),
      ...(missingColumns !== undefined ? { missingColumns } : {}),
      ...(scope ? { scope } : {}),
      ...(author !== undefined ? { author } : {}),
   };
}

/** A commit message or an author: 1 to `max` characters, with no NUL and no statement separator. */
function loadText(value: unknown, what: string, max: number): string {
   if (
      typeof value !== "string" ||
      value === "" ||
      [...value].length > max ||
      value.includes("\0")
   ) {
      throw badRequest(
         `'${what}' must be 1 to ${max} characters, with no NUL.`,
      );
   }
   // runSQL splits on the separator even inside a literal, so such a text would fail every retry with a 500.
   if (containsStatementSeparator(value)) {
      throw badRequest(`'${what}' may not contain a statement separator.`);
   }
   return value;
}

/** A replace's `scope`: a column, and the values of it the replace makes the table equal to the objects among. */
function loadScope(value: unknown): { column: string; values: string[] } {
   const scope = value as Record<string, unknown> | undefined;
   if (!scope || typeof scope !== "object" || Array.isArray(scope)) {
      throw badRequest("'scope' must be an object.");
   }
   onlyKeys(scope, ["column", "values"], "scope.");
   const { column, values } = scope;
   if (typeof column !== "string" || !LOAD_COLUMN.test(column)) {
      throw badRequest(
         "'scope.column' must be a lowercase column name ([a-z_][a-z0-9_]*).",
      );
   }
   if (
      !Array.isArray(values) ||
      values.length === 0 ||
      values.length > MAX_SCOPE_VALUES ||
      values.some(
         (v) =>
            typeof v !== "string" ||
            v.includes("\0") ||
            containsStatementSeparator(v),
      )
   ) {
      throw badRequest(
         `'scope.values' must list 1 to ${MAX_SCOPE_VALUES} strings, with no NUL and no statement separator.`,
      );
   }
   return { column, values: values as string[] };
}

/** A load's or a define's `key`: empty when absent, never an empty list. */
function loadKey(value: unknown): string[] {
   const key = stringList(value, "key", MAX_LOAD_KEYS, LOAD_COLUMN) ?? [];
   if (value !== undefined && key.length === 0) {
      throw badRequest("'key' must list at least one column.");
   }
   return key;
}

/** A load's or a define's `objects`: at least one. */
function loadObjects(value: unknown): string[] {
   const objects = stringList(value, "objects", MAX_LOAD_OBJECTS);
   if (!objects || objects.length === 0) {
      throw badRequest("'objects' must list at least one object.");
   }
   return objects;
}

/** An optional list of distinct strings, at most `max` long, each matching `pattern` when given. */
function stringList(
   value: unknown,
   what: string,
   max: number,
   pattern?: RegExp,
): string[] | undefined {
   if (value === undefined) return undefined;
   if (
      !Array.isArray(value) ||
      value.length > max ||
      value.some(
         (v) =>
            typeof v !== "string" || v === "" || (pattern && !pattern.test(v)),
      ) ||
      new Set(value).size !== value.length
   ) {
      throw badRequest(
         `'${what}' must be a list of at most ${max} distinct ${pattern ? "lowercase column names ([a-z_][a-z0-9_]*)" : "object URIs"}.`,
      );
   }
   return value as string[];
}

/** Refuses a schema the catalog does not record, read on the catalog database itself. */
async function requireRecordedSchema(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
): Promise<void> {
   const found = await pg(
      `SELECT 1 FROM ${pgIdent(catalog)}.ducklake_schema WHERE schema_name = ${pgLiteral(schema)} AND end_snapshot IS NULL`,
   );
   if (found.length === 0) throw noSuchSchema(catalog, schema);
}

const noSuchSchema = (catalog: string, schema: string) =>
   new CatalogAdminError(
      404,
      "SCHEMA_NOT_FOUND",
      `No schema '${schema}' in catalog '${catalog}'.`,
   );

/** Refuses with 404 a table the attached catalog does not list. */
async function requireTable(
   session: DuckDBConnection,
   catalog: string,
   schema: string,
   table: string,
): Promise<void> {
   const found = await rows(
      session,
      `SELECT 1 FROM duckdb_tables() WHERE database_name = '${escapeSQL(catalog)}' ` +
         `AND schema_name = '${escapeSQL(schema)}' AND table_name = '${escapeSQL(table)}'`,
   );
   if (found.length === 0) throw noSuchTable(catalog, schema, table);
}

const noSuchTable = (catalog: string, schema: string, table: string) =>
   new CatalogAdminError(
      404,
      "TABLE_NOT_FOUND",
      `No table '${schema}.${table}' in catalog '${catalog}'.`,
   );

/** The newest snapshot of a compaction of the table above `above` (the oldest with `oldest`), found by the plain message it commits under and the record it never carries (a load's caller may choose the same message). */
async function readCompaction(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   above: number,
   oldest = false,
): Promise<number | undefined> {
   const [snapshotId] = await readCompactions(
      pg,
      catalog,
      schema,
      table,
      above,
      oldest ? "ASC" : "DESC",
      1,
   );
   return snapshotId;
}

/** Every snapshot of a compaction of the table above `above`, in `order` (the first `limit` of them), found as {@link readCompaction} finds one. */
async function readCompactions(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   above: number,
   order: "ASC" | "DESC",
   limit?: number,
): Promise<number[]> {
   const rows = await pg(
      `SELECT snapshot_id FROM ${pgIdent(catalog)}.ducklake_snapshot_changes ` +
         `WHERE snapshot_id > ${above} AND commit_extra_info IS NULL AND author = ${pgLiteral(LOAD_COMMIT_AUTHOR)} ` +
         `AND commit_message = ${pgLiteral(compactionMessage(schema, table))} ORDER BY snapshot_id ${order}${limit === undefined ? "" : ` LIMIT ${limit}`}`,
   );
   return rows.map((row) => Number(row.snapshot_id));
}

/** The SHA-256 of an `Idempotency-Key`, which is all a load's record keeps of it: the key itself never reaches SQL text. */
function idempotencyKeyDigest(key: string | undefined): string | undefined {
   if (key === undefined) return undefined;
   if (key === "" || key.length > MAX_IDEMPOTENCY_KEY) {
      throw badRequest(
         `'Idempotency-Key' must be 1 to ${MAX_IDEMPOTENCY_KEY} characters.`,
      );
   }
   return sha256Hex(key);
}

/** A page position as a list's `after`: opaque to the caller, a snapshot id to this server. */
const encodeCursor = (snapshotId: number) =>
   Buffer.from(String(snapshotId)).toString("base64url");

function decodeCursor(after: string): number {
   const id = /^[A-Za-z0-9_-]+$/.test(after)
      ? Buffer.from(after, "base64url").toString()
      : "";
   if (!/^\d{1,15}$/.test(id)) {
      throw badRequest("'after' is not a cursor this server returned.");
   }
   return Number(id);
}

/** A load recorded in a snapshot, with what a read adds to it. */
interface StoredLoad {
   load: Load;
   requestDigest: string;
   author: string | null;
   commitMessage: string | null;
}

const withAuthor = ({ load, author, commitMessage }: StoredLoad): LoadRead => ({
   ...load,
   author,
   commitMessage,
});

/** Which of a table's loads {@link readLoads} selects. */
interface LoadFilter {
   limit: number;
   /** The load with this id. */
   id?: string;
   /** Snapshots below, and above, these ids. */
   below?: number;
   above?: number;
   /** The oldest loads first, not the newest. */
   oldestFirst?: boolean;
}

/** The loads {@link readLoadRows} found, without the rows that held none. */
async function readLoads(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   filter: LoadFilter,
): Promise<StoredLoad[]> {
   const found = await readLoadRows(pg, catalog, schema, table, filter);
   return found.flatMap((r) => (r.stored ? [r.stored] : []));
}

/** The newest snapshot the catalog has: a read made after it sees every record at or below it. */
async function readSnapshotHorizon(
   pg: CatalogQuery,
   catalog: string,
): Promise<number> {
   const [row] = await pg(
      `SELECT max(snapshot_id)::bigint AS id FROM ${pgIdent(catalog)}.ducklake_snapshot`,
   );
   return Number(row?.id ?? 0);
}

/** A live table's `column` (a scalar subquery), found by its folded schema and table names in the catalog's own tables. */
const liveTable = (
   meta: string,
   schema: string,
   table: string,
   column: "table_id" | "begin_snapshot" | "table_name",
) =>
   `(SELECT t.${column} FROM ${meta}.ducklake_table t JOIN ${meta}.ducklake_schema sc ON t.schema_id = sc.schema_id ` +
   `WHERE lower(sc.schema_name) = lower(${pgLiteral(schema)}) AND lower(t.table_name) = ${pgLiteral(table.toLowerCase())} ` +
   "AND sc.end_snapshot IS NULL AND t.end_snapshot IS NULL)";

/** Whether the catalog records a live table by this folded name. */
async function liveTableExists(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
): Promise<boolean> {
   const found = await pg(
      `SELECT 1 WHERE ${liveTable(pgIdent(catalog), schema, table, "table_id")} IS NOT NULL`,
   );
   return found.length > 0;
}

/** Whether the catalog records a live table by this folded name, its name as stored (`storedName`), and the package a build's ownership mark on it names (`<environment>/<package>`), in one read. */
async function readLiveTable(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
): Promise<{ exists: boolean; storedName?: string; owner?: string }> {
   const meta = pgIdent(catalog);
   const [row] = await pg(
      `SELECT t.name, tag.value FROM (SELECT ${liveTable(meta, schema, table, "table_id")} AS id, ${liveTable(meta, schema, table, "table_name")} AS name) t ` +
         `LEFT JOIN ${meta}.ducklake_tag tag ON tag.object_id = t.id AND tag.key = 'comment' AND tag.end_snapshot IS NULL ` +
         "WHERE t.id IS NOT NULL ORDER BY tag.begin_snapshot DESC LIMIT 1",
   );
   return {
      exists: row !== undefined,
      storedName: typeof row?.name === "string" ? row.name : undefined,
      owner: parseOwnedTableComment(row?.value),
   };
}

/**
 * The snapshots whose record starts with one of `prefixes` that also meet
 * `where`, newest first, read on the catalog database itself (one query) from
 * the snapshots their records are the `extra_info` of. The prefix is what keeps
 * one kind of record from being read as another's.
 */
function readRecords(
   pg: CatalogQuery,
   meta: string,
   prefixes: string[],
   where: string[],
   filter: { limit: number; oldestFirst?: boolean },
): Promise<Record<string, unknown>[]> {
   return pg(
      "SELECT c.snapshot_id, " +
         `to_char(s.snapshot_time AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS committed_at, ` +
         "c.author, c.commit_message, c.commit_extra_info " +
         `FROM ${meta}.ducklake_snapshot_changes c JOIN ${meta}.ducklake_snapshot s ON s.snapshot_id = c.snapshot_id ` +
         `WHERE ${[`(${prefixes.map((prefix) => `c.commit_extra_info LIKE ${pgLiteral(`${prefix}%`)}`).join(" OR ")})`, ...where].join(" AND ")} ` +
         `ORDER BY c.snapshot_id ${filter.oldestFirst ? "ASC" : "DESC"} LIMIT ${filter.limit}`,
   );
}

/** Whether the live table was made by a define: the snapshot that created it carries a define record. */
async function readDefinedTable(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
): Promise<boolean> {
   const meta = pgIdent(catalog);
   const found = await readRecords(
      pg,
      meta,
      [DEFINE_RECORD_PREFIX],
      [`c.snapshot_id = ${liveTable(meta, schema, table, "begin_snapshot")}`],
      { limit: 1 },
   );
   return found.length > 0;
}

/** A `{source}` copy recorded in the snapshot that created the live table. */
interface StoredCopy {
   snapshotId: number;
   requestDigest: string;
   created: boolean;
}

/** What a key committed on a table's live incarnation: a load, or the `{source}` copy that created it. */
type KeyedWrite =
   | { kind: "load"; stored: StoredLoad }
   | { kind: "copy"; stored: StoredCopy };

/** The write the live table has under `keyDigest`, in one read of both kinds of record; a key does not outlive a DELETE or a PUT replace, as the new table has a new snapshot. */
async function readKeyedWrite(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   keyDigest: string,
   above?: number,
): Promise<KeyedWrite | undefined> {
   const meta = pgIdent(catalog);
   const folded = foldedTableName(schema, table);
   const created = liveTable(meta, schema, table, "begin_snapshot");
   const has = (field: string, value: string) =>
      `position(${pgLiteral(`"${field}":${JSON.stringify(value)}`)} in c.commit_extra_info) > 0`;
   const kind = (prefix: string) =>
      `c.commit_extra_info LIKE ${pgLiteral(`${prefix}%`)}`;
   const [row] = await readRecords(
      pg,
      meta,
      [LOAD_RECORD_PREFIX, COPY_RECORD_PREFIX],
      [
         has("keyDigest", keyDigest),
         `((${kind(LOAD_RECORD_PREFIX)} AND ${has("table", folded)} AND c.snapshot_id >= ${created}) OR (${kind(COPY_RECORD_PREFIX)} AND c.snapshot_id = ${created}))`,
         ...(above === undefined ? [] : [`c.snapshot_id > ${above}`]),
      ],
      { limit: 1 },
   );
   if (!row) return undefined;
   let record: LoadRecord | CopyRecord;
   try {
      record = JSON.parse(String(row.commit_extra_info));
   } catch {
      return undefined;
   }
   if (record.keyDigest !== keyDigest) return undefined;
   const snapshotId = Number(row.snapshot_id);
   if ("publisherLoad" in record) {
      return record.publisherLoad === 1 && record.table === folded
         ? { kind: "load", stored: storedLoad(row, snapshotId, record) }
         : undefined;
   }
   return record.kind === "copy"
      ? {
           kind: "copy",
           stored: {
              snapshotId,
              requestDigest: record.requestDigest,
              created: record.created,
           },
        }
      : undefined;
}

/** Ends an earlier write's backend, so what the catalog database answers next about a commit in doubt is final; false (with `unconfirmed` told why) when it could not be ended. */
async function outcomeFinal(
   fence: TableLock["fence"],
   unconfirmed: (why: string) => void,
): Promise<boolean> {
   try {
      if ((await fence()).stuck.length === 0) return true;
      unconfirmed("an earlier backend would not end");
   } catch (error) {
      unconfirmed(errMessage(error));
   }
   return false;
}

/** Whether a flush that failed left the files it wrote gone: only a final outcome and a check that read can say so, else false. */
async function flushLostFiles(
   error: FlushOutcomeUnknownError,
   confirmed: () => Promise<boolean>,
   checkFiles: (
      fromSnapshot: number,
   ) => Promise<"present" | "missing" | "none">,
   unconfirmed: (why: string) => void,
): Promise<boolean> {
   if (!(await confirmed())) return false;
   try {
      return (await checkFiles(error.fromSnapshot)) === "missing";
   } catch (checkError) {
      unconfirmed(errMessage(checkError));
      return false;
   }
}

/** What a commit in doubt left behind: after the fence makes its outcome final, what `readBack` finds above `error.fromSnapshot`; the failure itself when the fence or the read could not confirm, or nothing landed. */
async function landedInDoubt<T>(
   error: CommitOutcomeUnknownError,
   fence: TableLock["fence"],
   unconfirmed: (why: string) => void,
   readBack: (above: number) => Promise<T | undefined>,
): Promise<T> {
   if (!(await outcomeFinal(fence, unconfirmed))) throw error;
   let found: T | undefined;
   try {
      found = await readBack(error.fromSnapshot);
   } catch (readError) {
      unconfirmed(errMessage(readError));
      throw error;
   }
   if (found === undefined) throw error;
   return found;
}

/** Whether the files a commit above `fromSnapshot` (and through `throughSnapshot`) wrote are in storage, or `none` when it left none live; a check that cannot be made is a failure after the commit. */
async function checkCommittedFiles(
   pgAfterCommit: CatalogQuery,
   target: {
      destinationName: string;
      destinationConnection: ApiConnection;
      schemaName: string;
      tableName: string;
   },
   fromSnapshot: number,
   throughSnapshot?: number,
): Promise<"present" | "missing" | "none"> {
   try {
      const files = await readFilesSince(
         pgAfterCommit,
         target.destinationName,
         target.schemaName,
         target.tableName,
         fromSnapshot,
         throughSnapshot,
      );
      if (files.length === 0) return "none";
      return await checkFilesPresent({ ...target, files });
   } catch (error) {
      throw error instanceof PostApplyError
         ? error
         : new CommittedLoadError(error);
   }
}

const keyReused = () =>
   new CatalogAdminError(
      409,
      "IDEMPOTENCY_KEY_REUSED",
      "The Idempotency-Key was used for a different request to this table; send a new key for a new request.",
   );

/** What a write answers when an earlier write's backend would not end: a keyed one may have met its own first send, so it resends; an unkeyed one is refused as busy. */
const predecessorStuck = (keyDigest: string | undefined) =>
   keyDigest
      ? loadInProgress(
           "predecessor",
           "An earlier write of this table has not ended; resend with the same Idempotency-Key shortly.",
        )
      : loadBusy(
           "predecessor",
           "An earlier write of this table has not ended; retry the write.",
        );

/**
 * A table's recorded loads, newest first (see {@link readRecords}). The record
 * is matched as text, then parsed and checked against the selection here, never
 * cast in SQL: a snapshot another writer annotated is a row with no load, not
 * an error.
 */
async function readLoadRows(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   filter: LoadFilter,
): Promise<{ snapshotId: number; stored?: StoredLoad }[]> {
   const meta = pgIdent(catalog);
   const has = (field: string, value: string) =>
      `position(${pgLiteral(`"${field}":${JSON.stringify(value)}`)} in c.commit_extra_info) > 0`;
   const where = [has("table", foldedTableName(schema, table))];
   if (filter.id) where.push(has("id", filter.id));
   if (filter.below !== undefined) {
      where.push(`c.snapshot_id < ${filter.below}`);
   }
   if (filter.above !== undefined) {
      where.push(`c.snapshot_id > ${filter.above}`);
   }
   const found = await readRecords(
      pg,
      meta,
      [LOAD_RECORD_PREFIX],
      where,
      filter,
   );
   const folded = foldedTableName(schema, table);
   return found.map((row) => {
      const snapshotId = Number(row.snapshot_id);
      let record: LoadRecord;
      try {
         record = JSON.parse(String(row.commit_extra_info));
      } catch {
         return { snapshotId };
      }
      if (
         record?.publisherLoad !== 1 ||
         record.table !== folded ||
         (filter.id && record.id !== filter.id)
      ) {
         return { snapshotId };
      }
      return { snapshotId, stored: storedLoad(row, snapshotId, record) };
   });
}

/** A load's record and the snapshot row it came from, as a {@link StoredLoad}. */
function storedLoad(
   row: Record<string, unknown>,
   snapshotId: number,
   record: LoadRecord,
): StoredLoad {
   return {
      load: {
         id: record.id,
         snapshotId,
         committedAt: String(row.committed_at),
         mode: record.mode,
         ...record.result,
         // A record from before rowsStale existed dropped no row.
         rowsStale: record.result.rowsStale ?? 0,
      },
      requestDigest: record.requestDigest,
      author: row.author == null ? null : String(row.author),
      commitMessage:
         row.commit_message == null ? null : String(row.commit_message),
   };
}

/**
 * The table's live data and delete files that a commit made after snapshot
 * `fromSnapshot` wrote: by file id, not by `begin_snapshot`, which a repeated
 * delete on one data file keeps from the first delete and a flushed file takes
 * from the earliest inlined row. Data and delete files draw their ids from one
 * counter (`next_file_id` of the snapshot), so everything written after that
 * snapshot has an id at or above its `next_file_id`; with that snapshot
 * expired, the nearest one before it, or 0. With `throughSnapshot`, the files
 * of commits after it are left out, by the same rule. The paths are as the
 * metadata stores them, relative to the data path or absolute.
 */
export async function readFilesSince(
   pg: CatalogQuery,
   catalog: string,
   schema: string,
   table: string,
   fromSnapshot: number,
   throughSnapshot?: number,
): Promise<{ id: number; path: string }[]> {
   for (const snapshot of [fromSnapshot, throughSnapshot ?? 0]) {
      if (!Number.isSafeInteger(snapshot) || snapshot < 0) {
         throw new Error("not a snapshot id");
      }
   }
   const meta = pgIdent(catalog);
   const tableId = liveTable(meta, schema, table, "table_id");
   const nextFileId = (snapshot: number) =>
      `COALESCE((SELECT next_file_id FROM ${meta}.ducklake_snapshot WHERE snapshot_id = ` +
      `(SELECT MAX(snapshot_id) FROM ${meta}.ducklake_snapshot WHERE snapshot_id <= ${snapshot})), 0)`;
   // A delete file of an ended data file keeps no end_snapshot but is never read, and `ducklake_list_files` no longer lists it.
   const readByLiveData = `data_file_id IN (SELECT data_file_id FROM ${meta}.ducklake_data_file WHERE end_snapshot IS NULL)`;
   const live = (idColumn: string, from: string, extra = "") =>
      `SELECT ${idColumn} AS id, path FROM ${meta}.${from} ` +
      `WHERE table_id = ${tableId} AND end_snapshot IS NULL AND ${idColumn} >= ${nextFileId(fromSnapshot)}` +
      (throughSnapshot === undefined
         ? ""
         : ` AND ${idColumn} < ${nextFileId(throughSnapshot)}`) +
      extra;
   const found = await pg(
      `${live("data_file_id", "ducklake_data_file")} UNION ALL ${live("delete_file_id", "ducklake_delete_file", ` AND ${readByLiveData}`)} ORDER BY id`,
   );
   return found.map((row) => ({ id: Number(row.id), path: String(row.path) }));
}

/** Drops a connection that has stopped answering by destroying its socket: node-pg has no public destroy, and `end()` waits for an `end` event a dead socket may never emit. */
function destroyConnection(client: Client): void {
   (
      client as unknown as { connection?: { stream?: { destroy(): void } } }
   ).connection?.stream?.destroy();
}

function identifier(value: unknown, what: string): string {
   if (typeof value !== "string" || !IDENT.test(value)) {
      throw badRequest(
         `'${what}' must be a plain identifier ([A-Za-z_][A-Za-z0-9_]*).`,
      );
   }
   return value;
}

/**
 * A catalog name the admin API attaches as: a plain identifier, and not a
 * catalog name DuckDB reserves. Refused before any Postgres lookup.
 */
function attachableCatalogName(value: unknown, what: string): string {
   const name = identifier(value, what);
   const refusal = reservedCatalogNameRefusal(name, `'${what}'`);
   if (refusal !== undefined) throw badRequest(refusal);
   return name;
}

/** A schema name the admin API may create: lowercase and not reserved. */
function schemaName(value: unknown, what: string): string {
   if (typeof value !== "string" || !READABLE_SCHEMA_NAME.test(value)) {
      throw badRequest(
         `'${what}' must be a lowercase name ([a-z_][a-z0-9_]*).`,
      );
   }
   refuseReserved(value);
   return value;
}

/** Appended to a load's refusal, so it says where tables go. */
const TABLE_SCHEMA_HINT =
   "; tables go in a schema created with PUT /catalogs/{catalog}/schemas/{schema}";

/** Refuses a name the engine owns or DuckLake needs, whatever its case, and the metadata catalogs' prefix, as `readableSchemas` does. */
function refuseReserved(schema: string, hint = ""): void {
   const folded = schema.toLowerCase();
   if (
      RESERVED_SCHEMAS.includes(folded) ||
      folded.startsWith(METADATA_CATALOG_PREFIX)
   ) {
      throw new CatalogAdminError(
         400,
         "SCHEMA_RESERVED",
         `'${schema}' is a reserved schema name${hint}.`,
      );
   }
}

async function requireSchema(
   session: DuckDBConnection,
   catalog: string,
   schema: string,
): Promise<void> {
   if (!(await schemaExists(session, catalog, schema))) {
      throw new CatalogAdminError(
         404,
         "SCHEMA_NOT_FOUND",
         `No schema '${schema}' in catalog '${catalog}'.`,
      );
   }
}

function optionalLimit(value: unknown, what: string): number | undefined {
   if (value === undefined) return undefined;
   if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
      throw badRequest(`'${what}' must be a non-negative integer.`);
   }
   return value;
}

function optionalGrace(value: unknown): string | undefined {
   if (value === undefined) return undefined;
   if (typeof value !== "string" || !INTERVAL.test(value.trim())) {
      throw badRequest(
         "'fileDeletionGrace' must be an interval like '1 day' or '12 hours'.",
      );
   }
   return value.trim();
}

async function setOptions(
   session: DuckDBConnection,
   name: string,
   options: { limit?: number; grace?: string },
): Promise<void> {
   // Recorded in the catalog with set_option, so every later attach reads them
   // (an ATTACH option lasts one session).
   if (options.limit !== undefined) {
      await session.runSQL(
         `CALL ${q(name)}.set_option('data_inlining_row_limit', ${options.limit})`,
      );
   }
   if (options.grace !== undefined) {
      await session.runSQL(
         `CALL ${q(name)}.set_option('delete_older_than', '${escapeSQL(options.grace)}')`,
      );
   }
}
