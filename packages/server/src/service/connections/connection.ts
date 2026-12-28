// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { withExtractSchemas } from "./destination_overlap";
import {
   type DigestConnection,
   FINGERPRINT_FAMILY,
   recordDigestConnections,
} from "./connection_digest_peers";
import { externalEnv } from "../../settings";
import "@malloydata/db-bigquery";
import type { BigQueryConnection } from "@malloydata/db-bigquery";
import "@malloydata/db-databricks";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { errMessage } from "../../utils";
import {
   heldDownRefusal,
   installDuckDBInstanceSharing,
   latchSetupCrash,
   mayHoldAttachments,
   mustEvictDuckDBConnection,
   recordAttachments,
   recordedAttachments,
   type RecordedAttachment,
   serializeAttachRun,
   setupCrashKey,
   setupCrashOf,
   withDuckDBIsolationScope,
} from "../duckdb/duckdb_instance_sharing";
import "@malloydata/db-duckdb/native";
import "@malloydata/db-mysql";
import { MySQLConnection } from "@malloydata/db-mysql";
import "@malloydata/db-postgres";
import {
   PooledPostgresConnection,
   type PostgresConnection,
   type PostgresSSLConfig,
} from "@malloydata/db-postgres";
// Registers the "publisher" connection type (proxies SQL to a remote Publisher);
// lookupConnection resolves it through the registry like any other type.
import "@malloydata/db-publisher";
import type { SnowflakeConnection } from "@malloydata/db-snowflake";
import "@malloydata/db-sqlserver";
import type { SQLServerConnection } from "@malloydata/db-sqlserver";
import "@malloydata/db-trino";
import type { TrinoConnection } from "@malloydata/db-trino";
import {
   Connection,
   contextOverlay,
   makeDigest,
   MalloyConfig,
   type QueryRecord,
   TableSourceDef,
} from "@malloydata/malloy";
import type { LookupConnection } from "@malloydata/malloy/connection";
import { AxiosError } from "axios";
import { AsyncLocalStorage } from "async_hooks";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { Client, Pool, PoolConfig } from "pg";
import { components } from "../../api";
import { ConnectionOrigin } from "../../config";
import {
   BadRequestError,
   DuckDBInstanceReplacingError,
   isLoadRefusal,
   markSessionSetupFailure,
   sessionBrokerRefusal,
   TableNotFoundError,
   UnconfiguredConnectionError,
} from "../../errors";
import { ownRefusal } from "../core/own_refusal";
import { unreadableSecretField } from "../../storage/sealed_values";
import { logAxiosError, logger } from "../../logger";
import {
   namesSecretConfigValue,
   redactLocation,
   redactSecrets,
} from "../../redaction";
import { assertSafePackageName } from "../../path_safety";
import {
   assertAttachableCatalogName,
   reservedCatalogNameRefusal,
} from "../core/reserved_catalog_names";
import {
   assembleEnvironmentConnections,
   type CoreConnectionsPojo,
   attachesUnderItsName,
   connectionPoolSizes,
   EnvironmentConnectionMetadata,
   removeUndefined,
} from "./connection_config";
import {
   attachCloudStorage,
   doesSecretExistInDuckDB,
   instanceSecretRenewers,
} from "./cloud_storage_secret";
import { connectionDialectOf, type CoreConnectionEntry } from "./types";
import { DUCKLAKE, managedSearchPathSql } from "./types/ducklake";
import type { DestinationAttachMode } from "./types/types";
import {
   applyExtensionSessionSettings,
   escapeSQL,
   installAndLoadExtension,
   runSQLRows,
   sanitizeSecretName,
} from "../duckdb/duckdb_session_setup";
import {
   buildPostgresConnectionString,
   postgresStatementTimeoutMs,
} from "./postgres_conninfo";
import { recordDriverDigest, secretFreeDigest } from "./secret_free_digest";
import { recordSessionCapConnections } from "../sessions/cap_findings";
import {
   attachEnvironmentOf,
   noteAttachEnvironment,
   releaseAttachReservations,
   takeAttachReservations,
} from "../sessions/duckdb_attach";
import { sessionBroker } from "../sessions/instance";
import {
   beginReadOnlyCatalogRead,
   brokeredPgPool,
   declarePostgresConnection,
   errorBreaksSession,
   LANE_SETTINGS,
   type BrokeredPgPool,
   reapplyLaneSettings,
} from "../sessions/postgres_sessions";
import {
   currentSessionScope,
   type SessionScope,
   withSessionScope,
} from "../sessions/scope";
import { buildSnowflakeConnection } from "./snowflake_connection";
import { extendBigQueryRequestTimeout } from "./bigquery_request_timeout";
import { guardBigQueryTruncation } from "./bigquery_truncation";
import { guardMySQLSessionSetup } from "./mysql_session_guard";
import {
   buildEnvironmentSqlServerConnection,
   type EnvironmentSQLServerConnection,
} from "./sqlserver_connection";
import { gcpImpersonationOverlay } from "./gcp_impersonation";
import { assertGoogleCredentialsIsNotADirectory } from "./google_credentials";
import {
   isManagedConnection,
   managedReadSchemas,
   managedSchemasOf,
   type HeldConnection,
   proxyRemoteTypeOf,
   recordConnectionConfigs,
   recordConnectionsAsConfigured,
   recordConnectionType,
} from "./connection_type";
import { POSTGRES } from "./types/postgres";
import { PUBLISHER, refusedProxyCredentials } from "./types/publisher";
import { refuseUnreadableSecret } from "./unreadable_secret";
import { SQLSERVER } from "./types/sqlserver";
import {
   managedCatalogMessage,
   managedCatalogRefusal,
   managedTablePathRefusal,
   scrubCatalogSuggestions,
} from "./managed_catalog_scope";
import {
   allowForLockdown,
   azureAllowPrefix,
   duckDBInstanceHasHoldersOutside,
   duckDBInstanceId,
   duckDBInstanceOf,
   isConfigurationFrozen,
   installDuckDBStatementLockdown,
   isLockedByOptions,
   lockDownDuckDBSession,
   relativeReadEntries,
   runExclusiveOnDuckDBInstance,
   runInternalSQL,
} from "../duckdb/duckdb_lockdown";
import {
   DUCKLAKE_ATTACH_FAILED,
   DUCKLAKE_CATALOG_UNAVAILABLE,
   DuckLakeCatalogUnavailableError,
} from "../duckdb/ducklake_catalog_unavailable";
import { installDuckDBSpillMarking } from "../duckdb/duckdb_spill";
import { installDuckDBStatementGate } from "../duckdb/duckdb_statement_gate";
import { installDuckDBTypeNames } from "../duckdb/duckdb_schema_names";
import {
   duckDBKillerOf,
   duckDBErrorLogFields,
   fatalLogFields,
   watchDuckDBKillers,
} from "../../duckdb_fatal";
import {
   duckDBCallsInFlight,
   hardCloseOwnedDuckDBConnections,
   installDuckDBHardClose,
   invalidatedInstanceOf,
   onDuckDBCallStart,
   onDuckDBInstanceDead,
   ownDuckDBConnection,
   retireEvictedDuckDBConnection,
   type DuckDBActiveInstance,
   type DuckDBEviction,
   whenDuckDBCallsDrain,
} from "../duckdb/duckdb_hard_close";
import { DestinationSessionPool } from "../duckdb/destination_session_pool";
import {
   enableStorageReadLogging,
   storageReadStatsEnabled,
} from "../duckdb/storage_read";
import {
   forgetDestinationSessions,
   noteDestinationSessions,
   sessionsPerDestination as destinationSessionsPerDestination,
} from "../duckdb/destination_sessions";
import { openProxy, type ProxyEndpoint } from "./proxy";
import { azureQualifiedPath } from "./azure_paths";
import { quoteIdentifier, TablePath } from "../core/quoting";
import { runSQLBounded } from "../core/bounded_sql";
import { canonicalJson, sha256Hex, short } from "../address/digest";

// One DuckDB instance per database file (duckdb_instance_sharing.ts).
installDuckDBInstanceSharing();
// One statement at a time per DuckDB connection (duckdb_statement_gate.ts),
// installed before the hard close so that counts queued statements.
installDuckDBStatementGate();
// Retired DuckDB connections free their native database at once
// (duckdb_hard_close.ts).
installDuckDBHardClose();
// Statements a locked instance refuses, checked before any of the above
// (duckdb_lockdown.ts).
installDuckDBStatementLockdown();
// A spill a package sandbox could not write, told apart from an encrypted
// write with the same words (duckdb_spill.ts). Last, so it sees what the
// caller gets.
installDuckDBSpillMarking();
// Column types DuckDB 2.0 names otherwise, read as 1.x named them (duckdb_schema_names.ts).
installDuckDBTypeNames();

type AttachedDatabase = components["schemas"]["AttachedDatabase"];
type ApiConnection = components["schemas"]["Connection"];
type ApiConnectionStatus = components["schemas"]["ConnectionStatus"];
type PublisherDuckDBOptions = {
   name: string;
   databasePath?: string;
   workingDirectory?: string;
   motherDuckToken?: string;
};

// The API connection plus the per-type objects that carry passwords and
// connection strings.
export type InternalConnection = ApiConnection & {
   postgresConnection?: components["schemas"]["PostgresConnection"];
   bigqueryConnection?: components["schemas"]["BigqueryConnection"];
   snowflakeConnection?: components["schemas"]["SnowflakeConnection"];
   trinoConnection?: components["schemas"]["TrinoConnection"];
   databricksConnection?: components["schemas"]["DatabricksConnection"];
   mysqlConnection?: components["schemas"]["MysqlConnection"];
   sqlserverConnection?: components["schemas"]["SqlserverConnection"];
   duckdbConnection?: components["schemas"]["DuckdbConnection"];
   ducklakeConnection?: components["schemas"]["DucklakeConnection"];
};

export async function isDatabaseAttached(
   connection: DuckDBConnection,
   dbName: string,
): Promise<boolean> {
   try {
      const existingDatabases = await runSQLBounded(
         connection,
         "SHOW DATABASES",
      );
      const rows = Array.isArray(existingDatabases)
         ? existingDatabases
         : existingDatabases.rows || [];

      logger.debug("connection.duckdb.databases.queried", {
         count: rows.length,
      });

      return rows.some((row: Record<string, unknown>) =>
         Object.values(row).some(
            (value) => typeof value === "string" && value === dbName,
         ),
      );
   } catch (error) {
      // Redact in case the error text carries a connection string.
      logger.warn("Failed to check existing databases", {
         ...duckDBErrorLogFields(error, (s) => redactSecrets(s, "operator")),
      });
      return false;
   }
}

function handleAlreadyAttachedError(error: unknown, dbName: string): void {
   if (error instanceof Error && error.message.includes("already exists")) {
      logger.info(`Database ${dbName} is already attached, skipping`);
   } else {
      throw error;
   }
}

/**
 * Whether `alias` is attached on `connection`'s instance; undefined when the
 * check itself failed, which says nothing about the catalog.
 */
async function aliasAttachedOnInstance(
   connection: DuckDBConnection,
   alias: string,
): Promise<boolean | undefined> {
   try {
      const rows = runSQLRows(
         await runInternalSQL(
            connection,
            `SELECT 1 FROM duckdb_databases() WHERE lower(database_name) = lower('${escapeSQL(alias)}')`,
         ),
      );
      return rows.length > 0;
   } catch {
      return undefined;
   }
}

/** A DuckLake catalog's attach, by the `ducklake` registry entry. */
function attachDuckLakeWithMode(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
   options: DestinationAttachMode,
): Promise<boolean> {
   return DUCKLAKE.destination!.attach(
      connection,
      dbName,
      { ducklakeConnection: ducklakeConfig },
      options,
   );
}

/**
 * The attach that creates a catalog (the admin API's POST /catalogs): read-write,
 * with encryption, which DuckLake records in the catalog at its creation. The
 * inlining limit is an ATTACH option for this session only; the create records it
 * in the catalog with `set_option`.
 */
export async function attachDuckLakeForCreate(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
   settings: {
      encrypted: boolean;
      dataInliningRowLimit?: number;
      onAttached?: () => void;
   },
): Promise<void> {
   await attachDuckLakeWithMode(connection, dbName, ducklakeConfig, {
      readOnly: false,
      origin: "storage-destination",
      encrypted: settings.encrypted,
      dataInliningRowLimit: settings.dataInliningRowLimit,
      onAttached: settings.onAttached,
   });
}

async function attachDuckLake(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
   options: {
      origin?: ConnectionOrigin;
      managed?: boolean;
      extractSchemas?: string[];
   } = {},
): Promise<void> {
   // Read-only unless the connection says otherwise in so many words: absent,
   // null and anything but `false` keep the pre-existing read-only attach.
   await attachDuckLakeWithMode(connection, dbName, ducklakeConfig, {
      readOnly: ducklakeConfig.readOnly !== false,
      origin: options.origin,
      managed: options.managed,
      extractSchemas: options.extractSchemas,
   });
}

async function setManagedSearchPath(
   connection: DuckDBConnection,
   dbName: string,
): Promise<void> {
   await connection.runSQL(managedSearchPathSql(dbName));
}

/**
 * Read-only DuckLake attach on a caller-owned session, for an operator path that
 * only looks (listing a storage destination's tables). Read-only whatever the
 * config's `readOnly` says: that flag is for serving the connection.
 */
export async function attachDuckLakeReadOnly(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
): Promise<void> {
   await attachDuckLakeWithMode(connection, dbName, ducklakeConfig, {
      readOnly: true,
      origin: "storage-destination",
   });
}

/**
 * {@link attachDuckLakeReadOnly}, unless the catalog does not exist yet: then it
 * attaches nothing and returns `false`. A catalog without a `metadataSchema` is
 * never found absent (the preflight cannot look it up); its attach decides.
 */
export async function attachDuckLakeReadOnlyIfPresent(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
): Promise<boolean> {
   return attachDuckLakeWithMode(connection, dbName, ducklakeConfig, {
      readOnly: true,
      skipIfAbsent: true,
      origin: "storage-destination",
   });
}

/**
 * Read-write DuckLake attach for a materialization build. Least privilege: only
 * ever used on a transient build session, never the serve connection.
 */
export async function attachDuckLakeReadWrite(
   connection: DuckDBConnection,
   dbName: string,
   ducklakeConfig: components["schemas"]["DucklakeConnection"],
): Promise<void> {
   await attachDuckLakeWithMode(connection, dbName, ducklakeConfig, {
      readOnly: false,
      origin: "storage-destination",
   });
}

/**
 * Whether a failed statement should re-resolve the storage credential and retry.
 * Exported so the spec tests this rule rather than a copy of it.
 */
export function shouldRenewStorageSecret(opts: {
   error: unknown;
   hasRenewer: boolean;
   alreadyRenewing: boolean;
}): boolean {
   return (
      opts.hasRenewer &&
      !opts.alreadyRenewing &&
      isExpiredCredentialError(opts.error)
   );
}

/**
 * Whether object storage refused an expired credential, as opposed to a wrong
 * one. Matched narrowly (`ExpiredToken`, S3's code): retrying a never-valid key
 * would hide a misconfiguration behind a silent second attempt.
 */
export function isExpiredCredentialError(error: unknown): boolean {
   const message =
      error instanceof Error
         ? error.message
         : typeof error === "string"
           ? error
           : "";
   return message.includes("ExpiredToken");
}

async function attachAzureStorage(
   connection: DuckDBConnection,
   attachedDb: AttachedDatabase,
   owner: AttachmentOwner,
   siblings: readonly AttachedDatabase[],
): Promise<void> {
   if (!attachedDb.azureConnection) {
      throw new Error(
         `Azure connection configuration missing for: ${attachedDb.name}`,
      );
   }

   const config = attachedDb.azureConnection;
   const allowPrefix = azureAllowPrefix(
      config.authType === "sas_token" ? config.sasUrl : config.fileUrl,
   );
   if (allowPrefix) allowForLockdown(connection, allowPrefix);

   // Extensions are loaded once in attachDatabasesToDuckDB.
   const secretName = azureSecretName(owner, attachedDb.name ?? "");

   let createSecretCommand: string;

   if (config.authType === "service_principal") {
      if (
         !config.tenantId ||
         !config.clientId ||
         !config.clientSecret ||
         !config.accountName
      ) {
         throw new Error(
            `Azure SPN auth requires tenantId, clientId, clientSecret, and accountName for: ${attachedDb.name}`,
         );
      }

      const escapedTenantId = escapeSQL(config.tenantId);
      const escapedClientId = escapeSQL(config.clientId);
      const escapedClientSecret = escapeSQL(config.clientSecret);
      const escapedAccountName = escapeSQL(config.accountName);

      // Scoped, as a SAS attachment's is, to the attachment's account and
      // directory: an unscoped secret would sign every `az://` read on the
      // instance, another attachment's account included.
      const dir = azureAllowPrefix(config.fileUrl);
      const scope = dir
         ? azureQualifiedPath(dir, config.accountName)
         : undefined;
      if (!scope) {
         logger.warn(
            `Azure file URL for ${attachedDb.name} names no container, or has a '.' or '..' segment; no secret is created and its blobs cannot be read as tables`,
         );
         return;
      }
      allowForLockdown(connection, scope);
      // The file URL's own spelling too, when the azure extension reads it
      // (`az://`, `abfss://`): author SQL written in it kept reading through
      // this secret when it had no scope. Not when another service principal
      // of this connection spells the same directory alike: DuckDB would sign
      // it with whichever secret sorts first, so it gets no credential and
      // the account-qualified path is the way to read it. An `https://` URL
      // is httpfs's, and was never signed by it.
      const scopes = [scope];
      const ownSpelling = azureExtensionSpelling(config.fileUrl);
      const sharedSpelling = siblings.some(
         (other) =>
            other !== attachedDb &&
            other.type === "azure" &&
            other.azureConnection?.authType === "service_principal" &&
            azureExtensionSpelling(
               other.azureConnection.fileUrl,
            )?.toLowerCase() === ownSpelling?.toLowerCase(),
      );
      if (ownSpelling && ownSpelling !== scope && !sharedSpelling) {
         scopes.push(ownSpelling);
      }

      createSecretCommand = `
         CREATE OR REPLACE SECRET ${secretName} (
            TYPE azure,
            PROVIDER service_principal,
            TENANT_ID '${escapedTenantId}',
            CLIENT_ID '${escapedClientId}',
            CLIENT_SECRET '${escapedClientSecret}',
            ACCOUNT_NAME '${escapedAccountName}',
            SCOPE [${scopes.map((prefix) => `'${escapeSQL(prefix)}'`).join(", ")}]
         );
      `;
   } else if (config.authType === "sas_token") {
      if (!config.sasUrl) {
         throw new Error(
            `Azure SAS token auth requires sasUrl for: ${attachedDb.name}`,
         );
      }

      // The token lives in a secret scoped to the attachment's directory, so
      // a model reads `az://` paths that carry no `sig=`: a table path is
      // compiled into the SQL and the model, and answered back.
      const scope = azureSasSecretScope(config.sasUrl);
      if (!scope) {
         logger.warn(
            `Azure SAS URL for ${attachedDb.name} names no container, or has a '.' or '..' segment; no secret is created and its blobs cannot be read as tables`,
         );
         return;
      }
      allowForLockdown(connection, scope.path);
      createSecretCommand = `
         CREATE OR REPLACE SECRET ${secretName} (
            TYPE azure,
            CONNECTION_STRING '${escapeSQL(`AccountName=${scope.account};BlobEndpoint=${scope.endpoint};SharedAccessSignature=${scope.token}`)}',
            SCOPE '${escapeSQL(scope.path)}'
         );
      `;
   } else {
      throw new Error(
         `Unsupported Azure auth type: ${config.authType} for: ${attachedDb.name}`,
      );
   }

   if (await doesSecretExistInDuckDB(connection, secretName)) {
      await connection
         .runSQL(`DETACH ${quoteIdentifier(attachedDb.name ?? "", "duckdb")};`)
         .catch(() => {});
   }
   await connection.runSQL(createSecretCommand);

   logger.info(`Created Azure secret: ${secretName}`);
   logger.info(`Azure ADLS connection configured for: ${attachedDb.name}`);
}

/**
 * A digest of the settings one database, or one whole connection, is attached
 * or configured with. Keys are sorted, so
 * the same settings digest the same whatever order they arrive in: an echoed
 * update has its withheld credentials put back after the other fields
 * (mergeConnectionUpdate), and a JSON column may store keys in its own order.
 * An order-sensitive digest would re-attach every such database on an edit
 * that did not touch it, failing queries in flight against it.
 */
export function attachmentDigest(config: object): string {
   return sha256Hex(canonicalJson(config));
}

/**
 * @param connectionName The Publisher connection the databases belong to. An
 *   earlier generation of it on the same DuckDB instance may have attached
 *   some already (duckdb_instance_sharing.ts, `recordedAttachments`): one whose
 *   settings changed is re-attached, and one no longer declared is detached.
 * @param generation The environment config build this connection belongs to.
 *   A draining older generation never undoes what a newer one attached.
 */
async function attachDatabasesToDuckDB(
   duckdbConnection: DuckDBConnection,
   attachedDatabases: AttachedDatabase[],
   connectionName: string,
   generation: number,
   environmentName?: string,
): Promise<void> {
   const owner: AttachmentOwner = {
      environment: environmentName ?? "",
      connection: connectionName,
   };
   // The object-storage types attach here; a database type attaches by its
   // registry entry.
   const storageAttachHandlers = {
      gcs: attachCloudStorage,
      s3: attachCloudStorage,
      azure: (connection: DuckDBConnection, attachedDb: AttachedDatabase) =>
         attachAzureStorage(connection, attachedDb, owner, attachedDatabases),
   };

   // Generic attach session: autoinstall follows the deployment policy.
   await applyExtensionSessionSettings(duckdbConnection);

   const hasAzure = attachedDatabases.some((db) => db.type === "azure");
   if (hasAzure) {
      await installAndLoadExtension(duckdbConnection, "azure");
      await installAndLoadExtension(duckdbConnection, "httpfs");
   }

   // The extensions above opened the connection, so its instance is known.
   await serializeAttachRun(duckdbConnection, connectionName, async () => {
      const previous = recordedAttachments(duckdbConnection, connectionName);
      if (previous && previous.generation > generation) {
         // A newer generation owns this connection's attachments here now.
         logger.info(
            `Connection ${connectionName} was edited since; leaving its attached databases to the newer connection`,
         );
         return;
      }
      // What the instance holds for this connection, kept current as each
      // database is replaced, so a run that fails partway leaves a record a
      // retry can finish from.
      const held = new Map<string, RecordedAttachment>(previous?.databases);
      const declared = new Set(attachedDatabases.map((db) => db.name || ""));
      try {
         for (const [name, recorded] of previous?.databases ?? []) {
            if (declared.has(name)) continue;
            // An earlier generation attached it and this one no longer
            // declares it.
            try {
               await detachAttachment(
                  duckdbConnection,
                  name,
                  recorded.type,
                  owner,
               );
               held.delete(name);
            } catch (error) {
               // Kept in the record, so the next generation tries again.
               logger.warn(`Failed to detach removed database ${name}`, {
                  ...duckDBErrorLogFields(error, (s) =>
                     redactSecrets(s, "operator"),
                  ),
               });
            }
         }

         for (const attachedDb of attachedDatabases) {
            const name = attachedDb.name || "";
            const reserved = attachesUnderItsName(attachedDb.type)
               ? reservedCatalogNameRefusal(
                    name,
                    `The attached database name on connection "${connectionName}"`,
                 )
               : undefined;
            if (reserved !== undefined) {
               // Never attached: an attach under a DuckDB-reserved catalog
               // name can damage a shared instance. Skipped rather than
               // failing the connection, because a config written before the
               // API refused these names must keep loading: a `temp` or
               // `memory` entry used to be skipped as already attached (it is
               // DuckDB's own catalog), and its connection worked.
               logger.error(`${reserved} It is not attached.`);
               continue;
            }
            const digest = attachmentDigest(attachedDb);
            try {
               const recorded = held.get(name);
               if (recorded !== undefined && recorded.digest !== digest) {
                  // Attached by an earlier generation with other settings:
                  // replace it, or the edit would not take effect until a
                  // restart.
                  await detachAttachment(
                     duckdbConnection,
                     name,
                     recorded.type,
                     owner,
                  );
                  held.delete(name);
               } else if (await isDatabaseAttached(duckdbConnection, name)) {
                  held.set(
                     name,
                     recorded ?? { digest, type: attachedDb.type ?? "" },
                  );
                  logger.info(
                     `Database ${attachedDb.name} is already attached, skipping`,
                  );
                  continue;
               }

               // Own keys only: a type naming an Object.prototype member
               // (`constructor`) would otherwise find a function that
               // attaches nothing and reports success.
               const storageType = attachedDb.type ?? "";
               const handler =
                  connectionDialectOf(attachedDb.type)?.attached?.attach ??
                  (Object.hasOwn(storageAttachHandlers, storageType)
                     ? storageAttachHandlers[
                          storageType as keyof typeof storageAttachHandlers
                       ]
                     : undefined);
               if (!handler) {
                  throw new Error(
                     `Unsupported database type: ${attachedDb.type}`,
                  );
               }

               try {
                  await handler(duckdbConnection, attachedDb);
               } catch (attachError) {
                  handleAlreadyAttachedError(
                     attachError,
                     attachedDb.name || "",
                  );
               }
               held.set(name, { digest, type: attachedDb.type ?? "" });
            } catch (error) {
               // A refusal keeps its own 503; it is no attach failure.
               if (isLoadRefusal(error)) throw error;
               // Attach errors echo the connection string (DuckDB embeds the
               // DSN).
               logger.error(`Failed to attach database ${attachedDb.name}`, {
                  ...duckDBErrorLogFields(error, (s) =>
                     redactSecrets(s, "operator"),
                  ),
               });
               throw new Error(
                  `Failed to attach database ${attachedDb.name}: ${(error as Error).message}`,
                  { cause: error },
               );
            }
         }
      } finally {
         // Whatever the instance holds for this connection now, so the next
         // generation, or a retry of this one, replaces it.
         recordAttachments(duckdbConnection, connectionName, {
            generation,
            databases: held,
         });
      }
   });
}

/**
 * Remove one database an earlier generation attached: the catalog, and the
 * secret its attach created, which is instance-wide too and is all a `gcs`,
 * `s3` or `azure` entry creates. Leaving the secret would keep a removed
 * entry's credentials in force on every later query of the instance.
 */
async function detachAttachment(
   duckdbConnection: DuckDBConnection,
   name: string,
   type: string,
   owner: AttachmentOwner,
): Promise<void> {
   await duckdbConnection.runSQL(
      `DETACH DATABASE IF EXISTS ${quoteIdentifier(name, "duckdb")};`,
   );
   releaseAttachReservations(duckdbConnection, name);
   const attached = connectionDialectOf(type)?.attached;
   const secret = attached
      ? attached.secretName?.(name)
      : type === "azure"
        ? azureSecretName(owner, name)
        : type === "gcs" || type === "s3"
          ? sanitizeSecretName(`${type}_${name}`)
          : undefined;
   if (secret !== undefined) {
      await duckdbConnection.runSQL(`DROP SECRET IF EXISTS ${secret};`);
   }
}

type ApiAzureConnection = components["schemas"]["AzureConnection"];

/**
 * Builds the actual Azure URL for a blob given an AzureConnection config.
 * Strips any glob pattern from the base URL and appends the blob name.
 */
function buildAzureFileUrl(
   azureConn: ApiAzureConnection,
   blobName: string,
): string {
   if (azureConn.authType === "sas_token" && azureConn.sasUrl) {
      const qIdx = azureConn.sasUrl.indexOf("?");
      const baseUrl =
         qIdx >= 0 ? azureConn.sasUrl.substring(0, qIdx) : azureConn.sasUrl;
      const token = qIdx >= 0 ? azureConn.sasUrl.substring(qIdx) : "";
      // A single-file URL has its filename replaced rather than appended to.
      if (/\.(parquet|csv|json|jsonl|ndjson)$/i.test(baseUrl)) {
         const dir = baseUrl.replace(/\/[^/]+$/, "");
         return `${dir}/${blobName}${token}`;
      }
      const cleanBase = baseUrl.replace(/\/\*[^/]*$/, "").replace(/\/+$/, "");
      return `${cleanBase}/${blobName}${token}`;
   } else if (azureConn.authType === "service_principal" && azureConn.fileUrl) {
      const url = azureConn.fileUrl;
      if (/\.(parquet|csv|json|jsonl|ndjson)$/i.test(url)) {
         return url.replace(/\/[^/]+$/, `/${blobName}`);
      }
      const base = url.replace(/\*[^/]*$/, "").replace(/\/+$/, "");
      return `${base}/${blobName}`;
   }
   throw new Error(
      `Cannot build Azure file URL: missing sasUrl or fileUrl in config`,
   );
}

/**
 * A service principal's file URL directory, as written, when DuckDB's azure
 * extension reads that spelling (`az://`, `azure://`, `abfss://`): the
 * prefix author SQL may name it by. Compared lower-cased.
 */
function azureExtensionSpelling(
   fileUrl: string | undefined,
): string | undefined {
   const dir = azureAllowPrefix(fileUrl);
   return dir && /^(?:az|azure|abfss?):\/\//i.test(dir) ? dir : undefined;
}

/** The environment and connection an attachment belongs to. */
export interface AttachmentOwner {
   environment: string;
   connection: string;
}

/**
 * An Azure attachment's secret name, unique to its environment, connection
 * and attachment: readable, with a digest of the three so two owners whose
 * names sanitize alike still get two secrets.
 */
export function azureSecretName(owner: AttachmentOwner, name: string): string {
   // Its own preimage, kept: it names a DuckDB secret.
   const digest = short(
      sha256Hex(canonicalJson([owner.environment, owner.connection, name])),
      12,
   );
   return sanitizeSecretName(
      `azure_${owner.environment}_${owner.connection}_${name}_${digest}`,
   );
}

/**
 * A SAS attachment's secret: the account, the blob endpoint, the token, and
 * the fully qualified `az://<account host>/<container>/<dir>/` it is scoped
 * to (the SAS URL's own directory, its account included). Undefined when the
 * URL names no container.
 */
function azureSasSecretScope(
   sasUrl: string,
):
   | { account: string; endpoint: string; token: string; path: string }
   | undefined {
   const query = sasUrl.indexOf("?");
   const token = query >= 0 ? sasUrl.slice(query + 1) : "";
   const host = /^https?:\/\/([^/?#]+)/i.exec(sasUrl);
   const dir = azureAllowPrefix(sasUrl);
   const path = dir ? azureQualifiedPath(dir) : undefined;
   if (!host || !path) return undefined;
   return {
      account: host[1].split(".")[0].toLowerCase(),
      endpoint: `${host[0]}/`,
      token,
      path,
   };
}

/**
 * Where a model's `<attachment>.<blob>` table is read, as a DuckDB string
 * literal: the blob's fully qualified `az://` path, which its attachment's
 * scoped secret signs (for a SAS attachment, never the signed URL, whose
 * `sig=` would be compiled into the SQL).
 */
function azureTablePath(
   azureConn: ApiAzureConnection,
   blobName: string,
): string {
   const url = buildAzureFileUrl(azureConn, blobName);
   const read = azureQualifiedPath(url.split("?")[0], azureConn.accountName);
   if (!read) {
      throw new Error(
         `Cannot read Azure blob ${blobName}: its path has a '.' or '..' segment, or its attachment's URL names no container or account`,
      );
   }
   return `'${escapeSQL(read)}'`;
}

/**
 * Resolves Azure attached-database table paths: `azure_schema.blob_name` in
 * fetchTableSchema becomes a quoted path the azure extension reads.
 */
class AzureDuckDBConnection extends DuckDBConnection {
   private azureDatabases: AttachedDatabase[];

   constructor(
      options: PublisherDuckDBOptions,
      azureDatabases: AttachedDatabase[],
   ) {
      super(options);
      this.azureDatabases = azureDatabases;
   }

   async fetchTableSchema(
      tableKey: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      const dotIdx = tablePath.indexOf(".");
      if (dotIdx > 0) {
         const schemaName = tablePath.substring(0, dotIdx);
         const blobName = tablePath.substring(dotIdx + 1);

         const azureDb = this.azureDatabases.find(
            (db) =>
               db.type === "azure" &&
               db.name === schemaName &&
               db.azureConnection,
         );

         if (azureDb) {
            const azureUrl = azureTablePath(azureDb.azureConnection!, blobName);
            logger.debug("Resolved Azure table path", {
               original: tablePath,
               resolved: azureUrl,
            });
            const result = await super.fetchTableSchema(tableKey, azureUrl);
            if (!result) {
               throw new TableNotFoundError(
                  `Azure file not found: ${redactLocation(azureUrl)}`,
               );
            }
            return result;
         }
      }

      const result = await super.fetchTableSchema(tableKey, tablePath);
      if (!result) {
         throw new TableNotFoundError(`Table ${tablePath} not found`);
      }
      return result;
   }
}

/**
 * The instance (or, before it opens, the connection) whose storage-secret
 * renewal the current async chain is running, so a statement the renewal
 * itself issues, on any session of that instance, does not renew again.
 */
const renewingStorageSecretOf = new AsyncLocalStorage<object>();

/**
 * One instance's storage-secret renewal state. The secret is the instance's,
 * shared by every session on it (a destination's session pool), so the
 * renewal is too: statements failing on two sessions at once share one.
 */
interface StorageSecretRenewalState {
   /**
    * The renewal in flight, shared by every statement that failed on the
    * expired credential meanwhile: the statement gate hands a session to the
    * next statement as soon as one fails, and the pool's other sessions run
    * their own, so a second can fail before the first's renewal has run, and
    * it must wait for that renewal, not give up. Resolves to whether the
    * renewal succeeded; it never rejects.
    */
   renewal?: Promise<boolean>;
   /**
    * How many renewals have completed. A statement that started before the
    * latest one completed ran on the old credential, so it runs again on the
    * new one rather than renewing a credential that is already fresh.
    */
   renewals: number;
}

const storageSecretRenewalStates = new WeakMap<
   object,
   StorageSecretRenewalState
>();

class DuckLakeConnection extends DuckDBConnection {
   private connectionName: string;
   private legacyDigest: string;
   private storageSecretRenewer?: () => Promise<void>;

   /** The instance the renewal state is keyed on; the connection before it opens. */
   private renewalKey(): object {
      return duckDBInstanceOf(this) ?? this;
   }

   private renewalState(): StorageSecretRenewalState {
      const key = this.renewalKey();
      let state = storageSecretRenewalStates.get(key);
      if (!state) {
         state = { renewals: 0 };
         storageSecretRenewalStates.set(key, state);
      }
      return state;
   }

   /** @see RenewableStorageSecret */
   setStorageSecretRenewer(renew: () => Promise<void>): void {
      this.storageSecretRenewer = renew;
   }

   /**
    * Runs SQL, re-resolving an expired object-storage credential once and retrying.
    *
    * The serve secret lives as long as the connection while a chain secret's
    * resolved credentials last about an hour. `REFRESH 'auto'` is the first
    * defence; this is the second. Without it a serve connection fails every read
    * with ExpiredToken after an hour while builds (fresh sessions) keep working.
    *
    * Reactive because resolving costs an STS round trip: per query that is a
    * call per read, and a timer needs a TTL nobody reports. The error is the
    * authoritative signal. Only once: a second failure is not an expiry.
    */
   async runSQL(
      sql: string,
      options?: Parameters<DuckDBConnection["runSQL"]>[1],
   ): Promise<Awaited<ReturnType<DuckDBConnection["runSQL"]>>> {
      const renewalsBefore = this.renewalState().renewals;
      try {
         return await super.runSQL(sql, options);
      } catch (error) {
         if (!(await this.renewedStorageSecretAfter(error, renewalsBefore))) {
            throw await this.catalogUnavailableOr(error);
         }
         try {
            return await super.runSQL(sql, options);
         } catch (rerunError) {
            throw await this.catalogUnavailableOr(rerunError);
         }
      }
   }

   /**
    * Streams SQL (the raw `sqlQuery` route) with {@link runSQL}'s recovery:
    * an expired credential is renewed and the statement run again once, and a
    * lost catalog is confirmed and reported typed. Both errors arrive before
    * the first row (DuckDB binds and opens the scan before it yields), so only
    * the first pull is checked, and nothing is buffered. An error after a row
    * has been yielded is thrown as it is: running again would repeat rows the
    * caller already has.
    */
   async *runSQLStream(
      sql: string,
      options?: Parameters<DuckDBConnection["runSQLStream"]>[1],
   ): AsyncIterableIterator<QueryRecord> {
      const renewalsBefore = this.renewalState().renewals;
      let rows = super.runSQLStream(sql, options);
      let first: IteratorResult<QueryRecord>;
      try {
         first = await rows.next();
      } catch (error) {
         if (!(await this.renewedStorageSecretAfter(error, renewalsBefore))) {
            throw await this.catalogUnavailableOr(error);
         }
         rows = super.runSQLStream(sql, options);
         try {
            first = await rows.next();
         } catch (rerunError) {
            throw await this.catalogUnavailableOr(rerunError);
         }
      }
      if (first.done) return;
      // A consumer that stops early (a cap, an abort) returns this stream; the
      // driver's must be returned too, or its statement is never released.
      // `yield*` forwards that, but not while the first row is held here.
      try {
         yield first.value;
         yield* rows;
      } finally {
         await rows.return?.(undefined);
      }
   }

   /**
    * Re-resolve the storage credential when `error` is an expired one, so
    * the caller runs its statement again; false, renewing nothing, otherwise.
    * A renewal already in flight is joined rather than started again, and
    * one that completed since the statement started (`renewalsBefore`) is
    * taken as done, so statements failing together share one renewal and each
    * runs once more. A renewal that fails (an STS outage) is logged once and
    * answers false to every statement sharing it, so each throws its own
    * expired-credential error, the storage refusal the caller is told of,
    * rather than the renewer's.
    */
   private async renewedStorageSecretAfter(
      error: unknown,
      renewalsBefore: number,
   ): Promise<boolean> {
      const renew = this.storageSecretRenewer;
      if (
         !renew ||
         !shouldRenewStorageSecret({
            error,
            hasRenewer: !!renew,
            // The renewal's own statement runs through runSQL: a failure there
            // is the renewal's to throw, not one to wait on itself for.
            alreadyRenewing:
               renewingStorageSecretOf.getStore() === this.renewalKey(),
         })
      ) {
         return false;
      }
      const state = this.renewalState();
      if (!state.renewal && state.renewals === renewalsBefore) {
         logger.info(
            "Object-storage credential expired; re-resolving and retrying once",
            { connection: this.connectionName },
         );
         const renewal = renewingStorageSecretOf
            .run(this.renewalKey(), renew)
            .then(
               () => {
                  state.renewals++;
                  return true;
               },
               (renewalError: unknown) => {
                  logger.warn(
                     "Object-storage credential renewal failed; answering the expired credential's refusal",
                     {
                        connection: this.connectionName,
                        error:
                           renewalError instanceof Error
                              ? renewalError.message
                              : String(renewalError),
                     },
                  );
                  return false;
               },
            )
            .finally(() => {
               if (state.renewal === renewal) state.renewal = undefined;
            });
         state.renewal = renewal;
      }
      // None in flight: one completed since the statement started, so its
      // credential is already fresh.
      return (await state.renewal) ?? true;
   }

   /**
    * `error`, or a {@link DuckLakeCatalogUnavailableError} when DuckDB failed
    * to resolve a name and the instance confirms this connection's catalog is
    * gone. The error alone cannot say: DuckDB 2.0 reports a three-part path
    * as `Catalog Error: Table with name "<catalog>.<schema>.<table>" does not
    * exist because schema "<catalog>.<schema>" does not exist`, and a
    * two-part one (`<catalog>.<table>`, a destination with no schema) as
    * `… because schema "<catalog>" does not exist`, as a misbinding does. So any
    * binder or catalog error is checked against the instance, and one whose
    * catalog is attached (a misbinding) is returned as it is. A confirmed loss
    * also drops the instance's cached check, so the next lookup checks again
    * and reopens the connection.
    */
   private async catalogUnavailableOr(error: unknown): Promise<unknown> {
      // A managed connection's errors name nothing outside `main`: DuckDB's
      // "Did you mean" suggests a table from any schema of the catalog.
      if (isManagedConnection(this)) error = scrubCatalogSuggestions(error);
      if (
         !/\b(Binder|Catalog) Error\b/.test(errMessage(error)) ||
         (await aliasAttachedOnInstance(this, this.connectionName)) !== false
      ) {
         return error;
      }
      forgetDuckLakeCatalogChecked(this, this.connectionName);
      return new DuckLakeCatalogUnavailableError(this.connectionName, {
         cause: error,
      });
   }

   constructor(options: PublisherDuckDBOptions) {
      super(options);
      this.connectionName = options.name;
      // Malloy hard-codes 'duckdb' as the digest's first part; dialectName is that same string.
      this.legacyDigest = makeDigest(
         this.dialectName,
         path.join(
            options.workingDirectory ?? "",
            `${options.name}_ducklake.duckdb`,
         ),
         options.workingDirectory,
         undefined,
      );
   }

   /**
    * The digest Malloy computed when this connection opened a
    * `<env>/<name>_ducklake.duckdb` file, which persisted-source addresses
    * already embed and which, unlike an in-memory path, differs per lake.
    */
   getDigest(): string {
      return this.legacyDigest;
   }

   /**
    * A compile's schema reads (`DESCRIBE`) run through `runRawSQL`, not
    * {@link runSQL}, so they confirm a lost catalog here: without it a
    * catalog lost after its check was cached fails every compile with an
    * untyped binder error while the cached check keeps lookups from ever
    * reopening the connection.
    */
   async fetchTableSchema(
      tableKey: string,
      tablePath: string,
   ): Promise<TableSourceDef> {
      const read = this.pathInCatalog(tablePath);
      // Before the schema read, on the path it reads: a DESCRIBE outside
      // `main` is itself the catalog metadata a managed connection keeps
      // from models.
      await this.assertManagedScope("A .table() source", (schemas) =>
         managedTablePathRefusal(read, this.connectionName, schemas),
      );
      try {
         const result = await super.fetchTableSchema(tableKey, read);
         if (!result) {
            throw new TableNotFoundError(
               `Table ${read} not found in connection ${this.connectionName}`,
            );
         }
         return result;
      } catch (error) {
         throw await this.catalogUnavailableOr(error);
      }
   }

   /** @see fetchTableSchema */
   async fetchSelectSchema(
      sqlRef: Parameters<DuckDBConnection["fetchSelectSchema"]>[0],
   ): Promise<Awaited<ReturnType<DuckDBConnection["fetchSelectSchema"]>>> {
      await this.assertManagedScope("A .sql() source", (schemas) =>
         managedCatalogRefusal(sqlRef.selectStr, this.connectionName, schemas),
      );
      try {
         return await super.fetchSelectSchema(sqlRef);
      } catch (error) {
         throw await this.catalogUnavailableOr(error);
      }
   }

   /**
    * On a connection configured `managed`, throw when `refusal` names a
    * reference outside the schemas it may read (managed_catalog_scope.ts).
    */
   private async assertManagedScope(
      what: string,
      refusal: (schemas: ReadonlySet<string>) => Promise<string | undefined>,
   ): Promise<void> {
      const schemas = managedSchemasOf(this);
      if (!schemas) return;
      const refused = await refusal(schemas);
      if (refused) {
         throw ownRefusal(
            new BadRequestError(
               managedCatalogMessage(what, this.connectionName, refused),
            ),
         );
      }
   }

   /**
    * The path a table read runs: a one- or two-part path is relative to this
    * catalog, so it gains the catalog's name unless its first part already
    * is it. Decided on the path's parts as DuckDB reads them, quoted or not.
    */
   private pathInCatalog(tablePath: string): string {
      const parts = TablePath.parts(tablePath, this.dialectName);
      if (
         parts === undefined ||
         parts.length > 2 ||
         (parts.length === 2 && parts[0] === this.connectionName)
      ) {
         return tablePath;
      }
      return `${this.connectionName}.${tablePath}`;
   }
}

export type EnvironmentMalloyConfig = {
   malloyConfig: MalloyConfig;
   apiConnections: InternalConnection[];
   /** A newer generation replaces this one, which now only drains: its lookups no longer list a held-down connection. */
   retire: () => void;
   // Releases both core-managed connections and Publisher wrapper-managed
   // DuckDB connections captured by wrapConnections.
   releaseConnections: () => Promise<void>;
};

function entryToDuckDBOptions(
   name: string,
   entry: CoreConnectionEntry,
   workingDirectory?: string,
): PublisherDuckDBOptions {
   const { is: _is, ...rest } = entry;
   if (workingDirectory !== undefined) {
      rest.workingDirectory = workingDirectory;
   }
   return { ...removeUndefined(rest), name };
}

// TLS mode for a proxied postgres connection, as pg connectionString query
// params. The tunnel ends at 127.0.0.1, so no hostname check is possible here:
// `verify-ca` checks the chain against NODE_EXTRA_CA_CERTS without the hostname,
// `no-verify` encrypts without checking, `disable` uses no TLS. `verify-full`
// needs an `ssl` object with `servername` (see resolveProxiedTls).
export function buildProxiedSslQuery(name: string, sslmode?: string): string {
   const caBundle = externalEnv("NODE_EXTRA_CA_CERTS");
   // Default to encrypting so a force-SSL target (common on RDS) is not
   // rejected for plaintext.
   const mode = sslmode ?? "no-verify";
   switch (mode) {
      case "disable":
         // Explicit, or pg falls back to the deployment's PGSSLMODE, which
         // would verify and fail the 127.0.0.1 hostname check.
         return "?sslmode=disable";
      case "no-verify":
         return "?sslmode=no-verify";
      case "verify-ca":
         // Backstop; validateConnectionShape checks the file is readable at
         // config load.
         if (!caBundle) {
            throw new Error(
               `Connection proxy on '${name}' uses sslmode 'verify-ca' but no trusted CA bundle is available (NODE_EXTRA_CA_CERTS is unset). Add the CA bundle to the image or use sslmode 'no-verify'.`,
            );
         }
         return `?uselibpqcompat=true&sslmode=verify-ca&sslrootcert=${encodeURIComponent(caBundle)}`;
      default:
         throw new Error(
            `Connection proxy on '${name}' has unsupported sslmode '${mode}' (expected disable | no-verify | verify-ca; verify-full is applied via the ssl object in resolveProxiedTls, not this query).`,
         );
   }
}

// A proxied connection's TLS mode as a connectionString query suffix, or for
// `verify-full` a raw `ssl` object: verifying the hostname through a tunnel
// needs `servername` set to the real host. pg keeps our `servername` because
// the socket targets an IP literal. Verification uses Node's bundled roots plus
// NODE_EXTRA_CA_CERTS, not the OS store (unless --use-system-ca).
export function resolveProxiedTls(
   name: string,
   host: string | undefined,
   sslmode?: string,
): { query: string; ssl?: PostgresSSLConfig } {
   if (sslmode === "verify-full") {
      if (!host) {
         // validateConnectionShape requires host; guard so servername is never
         // undefined.
         throw new Error(
            `Connection proxy on '${name}' uses sslmode 'verify-full' but has no host to verify against.`,
         );
      }
      return { query: "", ssl: { servername: host, rejectUnauthorized: true } };
   }
   return { query: buildProxiedSslQuery(name, sslmode) };
}

/**
 * A proxied Postgres connection's digest: the database it reaches (the
 * configured host, port, user and database), the bastion it is reached
 * through (its host and SSH port), and Publisher's own setupSQL. Never the tunnel's local endpoint,
 * whose port is chosen afresh each time the tunnel opens, and never a
 * credential. Read from config, so a digest read opens no tunnel.
 */
export function proxiedPostgresDigest(
   metadata: EnvironmentConnectionMetadata,
): string {
   const name = metadata.apiConnection.name!;
   const pg = metadata.apiConnection.postgresConnection ?? {};
   return makeDigest(
      POSTGRES.type,
      pg.host,
      pg.port === undefined ? undefined : String(pg.port),
      pg.userName,
      pg.databaseName,
      `ssh:${metadata.proxy?.ssh?.host ?? ""}:${metadata.proxy?.ssh?.port ?? 22}`,
      statementTimeoutSetupSQL(name, pg),
   );
}

export function buildProxiedPostgresConnection(
   metadata: EnvironmentConnectionMetadata,
   endpoint: ProxyEndpoint,
): EnvironmentPooledPostgresConnection {
   const name = metadata.apiConnection.name!;
   const pg = metadata.apiConnection.postgresConnection;
   if (!pg) {
      throw new Error(
         `Proxied connection '${name}' has type 'postgres' but no postgresConnection config.`,
      );
   }
   // Our own connectionString to the local tunnel endpoint; a tenant
   // connectionString cannot be tunneled and is rejected at config load.
   const enc = encodeURIComponent;
   const auth = pg.userName
      ? `${enc(pg.userName)}${pg.password ? `:${enc(pg.password)}` : ""}@`
      : "";
   const db = pg.databaseName ? `/${enc(pg.databaseName)}` : "";
   const { query, ssl } = resolveProxiedTls(name, pg.host, pg.sslmode);
   const connectionString = `postgresql://${auth}${endpoint.host}:${endpoint.port}${db}${query}`;
   const setupSQL = statementTimeoutSetupSQL(name, pg);
   const connection = new EnvironmentPooledPostgresConnection({
      name,
      connectionString,
      ...(ssl ? { ssl } : {}),
      ...(setupSQL ? { setupSQL } : {}),
      sessions: postgresSessionOptions(metadata),
   });
   const digest = proxiedPostgresDigest(metadata);
   connection.getDigest = () => digest;
   return connection;
}

/**
 * What the session broker needs of a Postgres connection beyond its client
 * config (docs/database-sessions.md §3): its identity's environment, its
 * `pooler`, and its own statement timeout, which a lane's wins over only
 * when lower.
 */
export interface PostgresSessionOptions {
   /** Its own pool sizes (`queryPoolSize`, `buildPoolSize`), over the settings'. */
   poolSizes?: { query?: number; build?: number };
   pooler?: "none" | "transaction";
   statementTimeoutMs?: number;
   buildStatementTimeoutMs?: number;
   /** A connection test's: a group of its own, every session a fresh login, closed after use. */
   probe?: boolean;
   /** The environment that names the connection, for /status. */
   environment?: string;
}

/**
 * `PooledPostgresConnection` whose pool is the process's session broker
 * (`sessions/broker.ts`): every statement it sends takes a lease from its
 * own `query` or `build` pool, in its scope's lane, and every catalog read
 * (a table or `.sql()` schema read, a catalog listing, a connection test,
 * the `metadata` lane) from its catalog connection, a second member on the
 * same login. A statement with no lane set goes in `query`.
 */
/** What Malloy's `PooledPostgresConnection` takes (its options form). */
type PostgresConnectionOptions = {
   name: string;
   host?: string;
   port?: number;
   username?: string;
   password?: string;
   databaseName?: string;
   connectionString?: string;
   setupSQL?: string;
   ssl?: boolean | PostgresSSLConfig;
};

export class EnvironmentPooledPostgresConnection extends PooledPostgresConnection {
   private readonly sessionOptions: PostgresSessionOptions;
   private brokered?: BrokeredPgPool;
   private brokeredOpening?: Promise<BrokeredPgPool>;
   private drained = false;

   constructor(
      options: PostgresConnectionOptions & {
         sessions?: PostgresSessionOptions;
      },
   ) {
      const { sessions, ...rest } = options;
      super(rest);
      this.sessionOptions = sessions ?? {};
   }

   // getPool() returns the broker's pool, shaped as pg's; this client config
   // is what each of its sessions logs in with.
   protected buildClientConfig(
      cfg: Parameters<PooledPostgresConnection["buildClientConfig"]>[0],
   ): PoolConfig {
      return {
         ...super.buildClientConfig(cfg),
         // Identifies these sessions in the database's pg_stat_activity; a
         // lent session's lane and path replace it (`application_name`).
         application_name: "malloy-publisher",
      };
   }

   /** This connection's member of its database's pool in the broker. */
   private async brokeredPool(): Promise<BrokeredPgPool> {
      if (this.drained) {
         throw new Error(
            `Connection '${this.name}' was closed: its configuration was replaced or removed`,
         );
      }
      if (this.brokered) return this.brokered;
      this.brokeredOpening ??= (async () => {
         const clientConfig = this.buildClientConfig(await this.readConfig());
         const setupSQL = (this as unknown as { setupSQL?: string }).setupSQL;
         if (this.behindPooler) {
            logger.warn(
               `Connection '${this.name}' is behind a transaction-mode pooler: its per-session setup (setupSQL, the statement timeout and lane settings) is not run, since a pooler can hand each statement another backend`,
            );
         }
         const pool = brokeredPgPool({
            connectionName: this.name,
            clientConfig,
            setup: (client) => this.connectionSetup(client),
            ...(setupSQL !== undefined ? { setupSQL } : {}),
            ...this.sessionOptions,
         });
         this.brokered = pool;
         return pool;
      })();
      return this.brokeredOpening;
   }

   async getPool(): Promise<Pool> {
      return (await this.brokeredPool()) as unknown as Pool;
   }

   /**
    * A brokered session of the catalog connection (the `metadata` lane),
    * shaped as the client Malloy's `.sql()` schema read (`fetchSelectSchema`)
    * asks `getClient()` for. The
    * base opens a session of its own there, outside any pool. `end()` gives
    * it back. The read runs the connection's setup SQL again on it:
    * harmless, as the setup only sets session settings.
    */
   protected async getClient(): Promise<Client> {
      const pool = await this.brokeredPool();
      let held: (Client & { release(err?: unknown): void }) | undefined;
      // A statement that cancelled or lost the session (a statement timeout
      // included) has it destroyed on end, not reset and lent again.
      let broke: unknown;
      let inTransaction = false;
      const own: Record<PropertyKey, unknown> = {
         connect: async () => {
            held = await pool.connect("metadata", "schema");
            // A session lent no lane settings (behind a pooler): its schema
            // read runs read-only, with the catalog timeouts, in a
            // transaction of its own, rolled back on end.
            if (
               (held as unknown as Record<symbol, unknown>)[LANE_SETTINGS] ===
               undefined
            ) {
               await beginReadOnlyCatalogRead(
                  held,
                  this.sessionOptions.statementTimeoutMs,
               );
               inTransaction = true;
            }
         },
         query: async (...args: unknown[]) => {
            if (held === undefined) {
               throw new Error("query before connect on a schema-read client");
            }
            try {
               return await (
                  held.query as (...a: unknown[]) => Promise<unknown>
               )(...args);
            } catch (error) {
               if (errorBreaksSession(error)) broke = error;
               throw error;
            }
         },
         end: async () => {
            if (inTransaction && held) {
               inTransaction = false;
               await held.query("ROLLBACK").catch((error: unknown) => {
                  broke = broke ?? error;
               });
            }
            held?.release(broke);
            held = undefined;
            broke = undefined;
         },
      };
      return new Proxy(own, {
         get: (target, prop) => {
            if (prop in target) return target[prop];
            // Before connect there is no session: undefined, so a call fails
            // loudly, and `await` does not take this for a promise.
            if (held === undefined) return undefined;
            const value = Reflect.get(held, prop) as unknown;
            return typeof value === "function" ? value.bind(held) : value;
         },
      }) as unknown as Client;
   }

   /**
    * The connection's setup, then, on a session the broker lent (Malloy's
    * `.sql()` schema read runs the setup again on it), the lane's settings
    * again: the setup's own `statement_timeout` would otherwise replace the
    * lane's, which already takes the lower of the two.
    */
   async connectionSetup(
      client: Parameters<PooledPostgresConnection["connectionSetup"]>[0],
   ): Promise<void> {
      // Behind a transaction-mode pooler a session setting lands on
      // whichever backend serves it, then on no one: none is run.
      if (this.behindPooler) return;
      // Malloy runs it on the session ahead of each statement, so a failure
      // in it is marked as the session's, never the statement's (#2664).
      try {
         await super.connectionSetup(client);
         await reapplyLaneSettings(client);
      } catch (err) {
         throw markSessionSetupFailure(err);
      }
   }

   private get behindPooler(): boolean {
      return this.sessionOptions.pooler === "transaction";
   }

   // A table's schema read is a catalog read: the `metadata` lane, whatever
   // lane the caller's own statements go in.
   async fetchTableSchema(
      ...args: Parameters<PooledPostgresConnection["fetchTableSchema"]>
   ): ReturnType<PooledPostgresConnection["fetchTableSchema"]> {
      return withSessionScope(metadataScope("schema"), () =>
         super.fetchTableSchema(...args),
      );
   }

   async fetchSelectSchema(
      ...args: Parameters<PooledPostgresConnection["fetchSelectSchema"]>
   ): ReturnType<PooledPostgresConnection["fetchSelectSchema"]> {
      return withSessionScope(metadataScope("sql-schema"), () =>
         super.fetchSelectSchema(...args),
      );
   }

   /** A connection test is a catalog read: the `metadata` lane. */
   async test(): Promise<void> {
      return withSessionScope(metadataScope("test"), () => super.test());
   }

   /** Leave the broker; resolves once every statement this connection runs has given its session back (an SSH tunnel then closes behind none). */
   async drain(): Promise<void> {
      // Closed for good: a caller still holding this wrapper (a retired
      // generation's) is refused rather than opening a new member with the
      // retired configuration, which nothing would close.
      this.drained = true;
      const pool = this.brokered ?? (await this.brokeredOpening);
      this.brokered = undefined;
      this.brokeredOpening = undefined;
      await pool?.end();
   }

   async close(): Promise<void> {
      await this.drain();
   }

   protected async withTlsHint<T>(op: () => Promise<T>): Promise<T> {
      try {
         return await super.withTlsHint(op);
      } catch (err) {
         throw withAggregateReason(err);
      }
   }
}

/** The `metadata` lane, keeping the caller's path when it already reads in that lane. */
function metadataScope(path: string): SessionScope {
   const scope = currentSessionScope();
   return {
      lane: "metadata",
      path: scope?.lane === "metadata" && scope.path ? scope.path : path,
   };
}

/**
 * Node connects to every address of a host name that has several
 * (`localhost`: ::1 and 127.0.0.1) and, when each fails, raises an
 * AggregateError whose message is empty, the reason only on its members
 * and its `code`. A schema read keeps nothing but the message, so a
 * refused connect would read as an empty, permanent error. Give it its
 * members' messages, keeping its code and the original as the cause.
 */
export function withAggregateReason(err: unknown): unknown {
   if (!(err instanceof AggregateError) || err.message !== "") return err;
   const messages = [
      ...new Set(
         err.errors
            .map((member) => (member instanceof Error ? member.message : ""))
            .filter((message) => message !== ""),
      ),
   ];
   if (messages.length === 0) return err;
   return Object.assign(new Error(messages.join("; "), { cause: err }), {
      code: (err as AggregateError & { code?: unknown }).code,
   });
}

function buildEnvironmentPostgresConnection(
   metadata: EnvironmentConnectionMetadata,
): EnvironmentPooledPostgresConnection {
   const name = metadata.apiConnection.name!;
   const pg = metadata.apiConnection.postgresConnection;
   if (!pg) {
      throw new Error(
         `Connection '${name}' has type 'postgres' but no postgresConnection config.`,
      );
   }
   // buildPostgresConnectionString applies the connection's sslmode, else the
   // deployment's PGSSLMODE, and returns undefined when there is nothing to
   // apply, in which case pg falls back to the individual fields.
   const setupSQL = statementTimeoutSetupSQL(name, pg);
   return new EnvironmentPooledPostgresConnection({
      name,
      connectionString: buildPostgresConnectionString(pg, {
         applySslmode: true,
      }),
      host: pg.host,
      port: pg.port,
      username: pg.userName,
      password: pg.password,
      databaseName: pg.databaseName,
      ...(setupSQL ? { setupSQL } : {}),
      sessions: postgresSessionOptions(metadata),
   });
}

/** A Postgres connection's session fields, for the broker. */
function postgresSessionOptions(
   metadata: EnvironmentConnectionMetadata,
): PostgresSessionOptions {
   const api = metadata.apiConnection;
   const timeout = api.postgresConnection
      ? postgresStatementTimeoutMs(api.name ?? "", api.postgresConnection)
      : undefined;
   const poolSizes = connectionPoolSizes(api);
   return {
      ...(poolSizes ? { poolSizes } : {}),
      ...(api.pooler ? { pooler: api.pooler } : {}),
      ...(api.buildStatementTimeoutMs !== undefined &&
      api.buildStatementTimeoutMs !== null
         ? { buildStatementTimeoutMs: api.buildStatementTimeoutMs }
         : {}),
      ...(timeout !== undefined ? { statementTimeoutMs: timeout } : {}),
      ...(metadata.probe ? { probe: true } : {}),
      ...(metadata.environmentName !== undefined
         ? { environment: metadata.environmentName }
         : {}),
   };
}

/**
 * The per-session SQL that applies a connection's statement timeout, or
 * undefined when it sets none. Run as the driver's setupSQL, so it executes on
 * every session - each pool acquire and each fresh client - rather than being
 * sent as a startup parameter, which a connection pooler can refuse.
 */
function statementTimeoutSetupSQL(
   name: string,
   pg: components["schemas"]["PostgresConnection"],
): string | undefined {
   const ms = postgresStatementTimeoutMs(name, pg);
   return ms === undefined ? undefined : `SET statement_timeout = ${ms}`;
}

/**
 * The class a DuckDB-backed connection is served through (DuckLake,
 * Azure-attached, or plain for `duckdb` and `motherduck`) and its
 * constructor's arguments. A plain one takes the options Malloy's own `duckdb`
 * factory is given (duckdb_connection_parity.spec.ts). The one choice both
 * {@link buildDuckDBConnection} and {@link duckDBDigestUnopened} make, so a
 * digest read never names another class than the one served.
 */
function duckDBServedClass(
   metadata: EnvironmentConnectionMetadata,
   entry: CoreConnectionEntry,
): [new (...args: never[]) => DuckDBConnection, unknown[]] {
   const options = entryToDuckDBOptions(
      metadata.apiConnection.name!,
      entry,
      metadata.workingDirectory,
   );
   if (metadata.isDuckLake) return [DuckLakeConnection, [options]];
   if (metadata.hasAzureAttachment) {
      return [AzureDuckDBConnection, [options, metadata.attachedDatabases]];
   }
   return [DuckDBConnection, [options]];
}

/** The wrapper a DuckDB-backed connection is served through ({@link duckDBServedClass}). */
export function buildDuckDBConnection(
   metadata: EnvironmentConnectionMetadata,
   entry: CoreConnectionEntry,
): DuckDBConnection {
   const [Class, args] = duckDBServedClass(metadata, entry);
   return Reflect.construct(Class, args) as DuckDBConnection;
}

/**
 * The digest of the connection {@link buildDuckDBConnection} serves, read
 * without opening it. db-duckdb's constructor starts `init()`, which opens
 * the database: for MotherDuck that loads (or downloads) the extension and
 * logs in with the token, a network round trip that can outlast the digest
 * read's timeout. The constructor here runs as written but with that open
 * skipped, so `getDigest()` reads the fields the constructor set and nothing
 * is opened, attached or locked. Read with no credential hashed into it, as
 * the lookup serves it ({@link applyConnectionFingerprint}).
 */
export function duckDBDigestUnopened(
   metadata: EnvironmentConnectionMetadata,
   entry: CoreConnectionEntry,
): string {
   const connection = duckDBUnopened(metadata, entry);
   return secretFreeDigest(connection) ?? connection.getDigest();
}

/** The connection {@link duckDBDigestUnopened} reads. It runs no statement. */
function duckDBUnopened(
   metadata: EnvironmentConnectionMetadata,
   entry: CoreConnectionEntry,
): DuckDBConnection {
   const [Class, args] = duckDBServedClass(metadata, entry);
   // The served class with `init()` (the open its constructor starts)
   // replaced by a no-op; every other member is the class's own. Guarded by
   // connection_digest_readers.spec.ts, "opens no DuckDB instance", which
   // spies on DuckDBInstance.create: a db-duckdb release that opens anywhere
   // but `init()` fails it.
   function Unopened() {}
   Unopened.prototype = Object.create(Class.prototype, {
      init: { value: () => Promise.resolve() },
   });
   return Reflect.construct(Class, args, Unopened) as DuckDBConnection;
}

/**
 * Whether Malloy builds `entry` with its `duckdb` factory: plain, motherduck,
 * Azure-attached and DuckLake entries, each served through
 * {@link buildDuckDBConnection}.
 */
function buildsWithMalloyDuckDB(entry: unknown): boolean {
   return (entry as { is?: unknown } | undefined)?.is === "duckdb";
}

function getMetadataForLookup(
   metadata: Map<string, EnvironmentConnectionMetadata>,
   name?: string,
): EnvironmentConnectionMetadata | undefined {
   return name ? metadata.get(name) : undefined;
}

/**
 * Make a connection's digest the caller-supplied API `fingerprint`, verbatim;
 * without one, the driver's digest with no credential hashed into it
 * (secret_free_digest.ts).
 *
 * The fingerprint is the caller-declared data identity (secret-free, stable
 * across credential rotation). Either replaces `getDigest()` everywhere a
 * digest is read: build planning, the package-load worker's metadata RPC, and
 * Malloy's serve-time manifest resolution.
 *
 * Overriding it on the resolved instance, inside the one `lookupConnection`
 * wrapper, keeps build-time and serve-time ids identical; per-call-site
 * application would risk divergence and a silent live-serving fallback. The
 * fingerprint is an opaque token: never re-hashed, logged or parsed.
 */
export function applyConnectionFingerprint(
   connection: Connection,
   metadata: EnvironmentConnectionMetadata | undefined,
): Connection {
   // Before the override below: a stored identity's D3 digest is the
   // driver's, never the fingerprint.
   recordDriverDigest(connection);
   const digest =
      metadata?.apiConnection.fingerprint || secretFreeDigest(connection);
   if (digest) {
      connection.getDigest = () => digest;
   }
   return connection;
}

/**
 * `connection` with what its settings say of it recorded: its configured
 * type, whether it is managed, and its digest.
 */
function withConfiguredIdentity(
   connection: Connection,
   metadata: EnvironmentConnectionMetadata | undefined,
): Connection {
   recordConnectionType(connection, metadata?.apiConnection.type, {
      managed: metadata?.apiConnection.managed === true,
      schemas: managedReadSchemas(metadata?.apiConnection ?? {}),
      config: metadata?.apiConnection,
      ...proxyRemoteType(connection, metadata?.apiConnection.type),
   });
   return applyConnectionFingerprint(connection, metadata);
}

function isDuckDBConnection(
   connection: Connection,
): connection is DuckDBConnection {
   return connection instanceof DuckDBConnection;
}

/**
 * Per locked instance, the DuckLake catalogs checked attached on it. A lock
 * never lifts and nothing can ATTACH or DETACH through Publisher after it, so
 * a check holds until a read finds the catalog missing
 * ({@link forgetDuckLakeCatalogChecked}); a lookup does not query the
 * instance each time.
 */
const checkedDuckLakeCatalogs = new WeakMap<object, Set<string>>();

/** Per instance, the catalogs found missing from it, logged once. */
const missingDuckLakeCatalogs = new WeakMap<object, Set<string>>();

/** The instances whose death or lost catalog was reported to `onDuckDBReopened`, once each. */
const reportedDeadInstances = new WeakSet<object>();

function duckLakeInstanceKey(connection: DuckDBConnection): object {
   return duckDBInstanceOf(connection) ?? connection;
}

function duckLakeCatalogChecked(
   connection: DuckDBConnection,
   name: string,
): boolean {
   return (
      checkedDuckLakeCatalogs.get(duckLakeInstanceKey(connection))?.has(name) ??
      false
   );
}

function markDuckLakeCatalogChecked(
   connection: DuckDBConnection,
   name: string,
): void {
   const key = duckLakeInstanceKey(connection);
   let names = checkedDuckLakeCatalogs.get(key);
   if (!names) {
      names = new Set();
      checkedDuckLakeCatalogs.set(key, names);
   }
   names.add(name);
}

function forgetDuckLakeCatalogChecked(
   connection: DuckDBConnection,
   name: string,
): void {
   checkedDuckLakeCatalogs.get(duckLakeInstanceKey(connection))?.delete(name);
}

/** Record `name` missing on `connection`'s instance; true the first time. */
function noteDuckLakeCatalogMissing(
   connection: DuckDBConnection,
   name: string,
): boolean {
   const key = duckLakeInstanceKey(connection);
   let names = missingDuckLakeCatalogs.get(key);
   if (!names) {
      names = new Set();
      missingDuckLakeCatalogs.set(key, names);
   }
   if (names.has(name)) return false;
   names.add(name);
   return true;
}

/** Managed DuckLake connections that set their search path on a locked instance. */
const managedSearchPathSet = new WeakSet<Connection>();

/** Environment config builds so far, numbering each one's generation. */
let environmentConfigGenerations = 0;

/**
 * A `publisher` proxy's remote connection type, as `recordConnectionType`
 * takes it; nothing for any other connection. Recorded for the proxies under
 * `connections` only: a destination proxy (the lake entry simulation accepts)
 * is never in a config this builds, since rebuildDestinationMalloyConfig
 * passes only the named destinations, so reading its type is the simulation
 * core's job.
 */
function proxyRemoteType(
   connection: object,
   type: string | undefined,
): { remoteType?: string } {
   return type === PUBLISHER.type
      ? { remoteType: proxyRemoteTypeOf(connection) }
      : {};
}

/** `connections` as an environment holds them over `destinations`: each checked and cloned, the refusals a write makes; builds and registers nothing. */
export function assembleOverDestinations(
   connections: ApiConnection[],
   destinations: readonly ApiConnection[],
   environmentPath: string,
   origin: ConnectionOrigin = "connection",
): ReturnType<typeof assembleEnvironmentConnections> {
   return assembleEnvironmentConnections(
      withExtractSchemas(connections, destinations),
      environmentPath,
      origin,
   );
}

/**
 * @param isUpdateConnectionRequest Forces a DuckLake re-ATTACH even when the
 *   catalog is already attached, so a generation replacing one after a config
 *   change rebinds to the new catalog DSN and storage secrets rather than the
 *   prior attach state. Only the DuckLake branch reads it.
 * @param options.origin "storage-destination" for the operator's own storage
 *   destinations, which the S3 credential-chain policy treats differently.
 * @param options.onDuckDBReopened Called when a DuckDB connection was closed
 *   so the next lookup reopens it, because its instance died or a DuckLake
 *   one was found without its catalog on its locked instance: anything
 *   memoized against the closed connection (a compiled serve shape) must be
 *   dropped.
 */
export function buildEnvironmentMalloyConfig(
   connections: ApiConnection[] = [],
   environmentPath: string = "",
   isUpdateConnectionRequest: boolean = false,
   {
      origin = "connection",
      openProxy: openTunnel = openProxy,
      onDuckDBReopened,
      sessionsPerDestination,
      destinations = [],
      probe = false,
      environmentName,
      assembled: checked,
   }: {
      origin?: ConnectionOrigin;
      openProxy?: typeof openProxy;
      onDuckDBReopened?: (name: string) => void;
      /**
       * Sessions per DuckLake storage destination; the setting when omitted.
       * Only a storage destination pools: an environment DuckLake connection
       * keeps one session, which `temporaryTable` and caller SQL rely on.
       */
      sessionsPerDestination?: number;
      /**
       * The environment's storage destinations: a managed connection over one's
       * catalog also reads the schema it writes extracts into
       * (destination_overlap.ts `withExtractSchemas`). What a connection's
       * config says of them is never read.
       */
      destinations?: readonly ApiConnection[];
      /** A connection test's: every session logs in fresh (`probe`). */
      probe?: boolean;
      /** The environment the connections belong to, as /status names them. */
      environmentName?: string;
      /** `connections` already assembled over `destinations` ({@link assembleOverDestinations}), by a caller that refused first. */
      assembled?: ReturnType<typeof assembleEnvironmentConnections>;
   } = {},
): EnvironmentMalloyConfig {
   const poolSize =
      origin === "storage-destination"
         ? (sessionsPerDestination ?? destinationSessionsPerDestination())
         : 1;
   const assembled =
      checked ??
      assembleOverDestinations(
         connections,
         destinations,
         environmentPath,
         origin,
      );
   for (const metadata of assembled.metadata.values()) {
      if (probe) metadata.probe = true;
      if (environmentName !== undefined) {
         metadata.environmentName = environmentName;
      }
   }
   // Orders this build's attachments against other builds' on a shared
   // DuckDB instance (attachDatabasesToDuckDB).
   const generation = ++environmentConfigGenerations;
   // Promises are cached so concurrent lookups share one build and never leak a
   // losing instance's pool. One cache per branch keeps the concrete subtype.
   const duckDBCache = new Map<string, Promise<DuckDBConnection>>();
   // A storage destination's session pool, keyed like duckDBCache, whose
   // entry is the pool's primary (destination_session_pool.ts).
   const duckLakePools = new Map<
      string,
      DestinationSessionPool<DuckLakeConnection>
   >();
   // The member each pool is joining, a holder of its instance before it
   // settles, so a lost-catalog check does not count it as another's.
   const duckLakeJoining = new Map<string, Set<DuckLakeConnection>>();
   // Destinations whose join statement killed an instance: no session joins them again.
   const joinsKilled = new Set<string>();
   // Each DuckDB connection's setup-crash latch key, which digests its whole config: computed once per generation, since a lookup reads it on every call.
   const setupCrashKeys = new Map<string, string>();
   let stopWatchingDeaths: (() => void) | undefined;
   let poolsReleased = false;
   // Set when a newer generation replaces this one, which then only drains.
   let retired = false;
   const snowflakeConnectionCache = new Map<
      string,
      Promise<SnowflakeConnection>
   >();
   const proxyConnectionCache = new Map<
      string,
      Promise<EnvironmentPooledPostgresConnection>
   >();
   const postgresConnectionCache = new Map<
      string,
      Promise<EnvironmentPooledPostgresConnection>
   >();
   // SQL Server, whose sessions come from the broker (sqlserver_connection.ts).
   const sqlserverConnectionCache = new Map<
      string,
      Promise<EnvironmentSQLServerConnection>
   >();
   const proxyEndpoints = new Map<string, ProxyEndpoint>();
   const attachPromises = new WeakMap<Connection, Promise<void>>();
   // One DuckLake ATTACH per connection object, shared by concurrent lookups.
   const duckLakeAttaches = new WeakMap<Connection, Promise<void>>();
   // DuckDB connections evicted (their instance lost the catalog or died): a
   // lookup holding one looks up again rather than return it.
   const evictedDuckDBs = new WeakMap<Connection, DuckDBEviction>();
   // Each evicted connection's close, which a lookup going on to the fresh
   // instance waits for: opened sooner, the fresh connection would join the
   // old instance while the closing connection still holds it.
   const duckDBClosing = new WeakMap<Connection, Promise<void>>();
   // The connection each cached DuckDB promise resolves to, read
   // synchronously so a reopen drops it before any other lookup runs.
   const duckDBCurrent = new Map<string, DuckDBConnection>();
   const closePromises = new WeakMap<Connection, Promise<void>>();
   // An evicted tunnel has left the caches, so release finds its cleanup here.
   const evictions = new Set<Promise<void>>();

   // pg-pool rejects a second end(), so every close path shares one run.
   function closeOnce(connection: Connection): Promise<void> {
      let closePromise = closePromises.get(connection);
      if (!closePromise) {
         closePromise = connection.close().finally(() => {
            // An attach keeps its sessions until the native calls still
            // running on the closed connection settle (a long query's
            // disconnect is deferred until then): released sooner, its
            // database would admit more than its cap.
            whenDuckDBCallsDrain(
               connection,
               takeAttachReservations(connection),
            );
            // A removed or replaced connection's refused attaches leave
            // /status with it; a replacement that is refused again says so.
            sessionBroker().forgetRefusedAttaches(
               connection.name,
               attachEnvironmentOf(connection),
            );
         });
         closePromises.set(connection, closePromise);
      }
      return closePromise;
   }

   // The first configured connection, which a lookup naming none resolves to
   // (Malloy's managed lookup).
   const defaultConnectionName = Object.keys(assembled.pojo.connections)[0];
   /**
    * Build `name`'s connection inside its DuckDB isolation scope: this
    * environment's (or destination root's) connections never share a DuckDB
    * instance with another's, whatever db-duckdb's share key digests
    * (duckdb_instance_sharing.ts).
    */
   function inIsolationScope<T>(name: string | undefined, build: () => T): T {
      const resolved = name ?? defaultConnectionName;
      return withDuckDBIsolationScope(
         {
            owner:
               origin === "storage-destination" ? "destination" : "environment",
            root: environmentPath,
            kind:
               (resolved !== undefined
                  ? assembled.metadata.get(resolved)?.apiConnection.type
                  : undefined) ?? "unknown",
            current: () => !retired && !poolsReleased,
         },
         build,
      );
   }

   const malloyConfig = new MalloyConfig(assembled.pojo, {
      config: contextOverlay({ rootDirectory: environmentPath }),
      // Resolves bigquery `authClient: {gcpImpersonation}` references (see
      // gcp_impersonation.ts); consulted only when a connection carries one.
      gcpImpersonation: gcpImpersonationOverlay(),
   });
   // Which connections may share a digest, and so an address (see
   // connection_digest_peers.ts).
   recordDigestConnections(
      malloyConfig,
      connectionDigestReaders(assembled, environmentPath),
   );
   // Each connection's configuration, by name: what a failure to open one
   // is redacted against.
   recordConnectionConfigs(
      malloyConfig,
      (name) => assembled.metadata.get(name)?.apiConnection,
   );
   // Each connection's facts with nothing opened: what a compile from a
   // version's input contract needs of it.
   recordConnectionsAsConfigured(
      malloyConfig,
      connectionsAsConfigured(assembled, environmentPath),
   );
   // The attaches the broker refuses (sessions-cap-too-small), for its
   // packages' warnings.
   if (origin === "connection") {
      recordSessionCapConnections(malloyConfig, environmentName);
   }
   // Each DuckLake destination keeps its own sessions, all waiting on the
   // process's one native pool: warn when the sum outgrows it.
   if (origin === "storage-destination") {
      noteDestinationSessions(
         environmentPath,
         malloyConfig,
         [...assembled.metadata.values()].filter((m) => m.isDuckLake).length,
      );
   }

   async function attachOnce(
      connection: Connection,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<void> {
      const connectionName = metadata.apiConnection.name ?? "";
      if (
         !isDuckDBConnection(connection) ||
         // Declaring none still detaches what an earlier generation attached.
         (metadata.attachedDatabases.length === 0 &&
            !mayHoldAttachments(connection, connectionName))
      ) {
         return;
      }

      // A locked instance already holds this setup: its key digests the
      // attached databases (duckdb_lockdown.ts), and no ATTACH could run on it.
      if (isConfigurationFrozen(connection)) return;

      let attachPromise = attachPromises.get(connection);
      if (!attachPromise) {
         // The environment its attaches are reported under in /status.
         if (metadata.environmentName !== undefined) {
            noteAttachEnvironment(connection, metadata.environmentName);
         }
         // One ATTACH run per connection object per config generation.
         attachPromise = attachDatabasesToDuckDB(
            connection,
            metadata.attachedDatabases,
            connectionName,
            generation,
            metadata.environmentName,
         );
         // Evict a rejected run so a later lookup can retry: every attach handler
         // reaches the network, and a cached failure would make one transient
         // blip permanent until the environment is rebuilt.
         attachPromise.catch(() => {
            if (attachPromises.get(connection) === attachPromise) {
               attachPromises.delete(connection);
            }
         });
         attachPromises.set(connection, attachPromise);
      }
      await attachPromise;
   }

   /**
    * Attach a DuckLake connection's catalog, once per connection object:
    * concurrent first lookups share one attach. Two attaches of one catalog
    * racing the lock lost it: the first lookup locked the instance between
    * the second's ATTACH and its storage secret, the refused secret's cleanup
    * detached the catalog, and the locked instance could never attach it
    * again. The attach also runs exclusive of any lockdown of its instance
    * (runExclusiveOnDuckDBInstance), so a lock never lands inside it.
    */
   function attachDuckLakeOnce(
      connection: DuckLakeConnection,
      name: string,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<void> {
      let attach = duckLakeAttaches.get(connection);
      if (!attach) {
         attach = (async () => {
            // A locked instance holds this exact catalog setup (its key
            // digests the DuckLake config, duckdb_lockdown.ts), and no ATTACH
            // could run on it: an edit opens a fresh instance.
            if (isConfigurationFrozen(connection)) return;
            // Also opens the instance, so the exclusive step below is keyed
            // on it rather than on this connection alone.
            const attached = await isDatabaseAttached(connection, name);
            if (attached && !isUpdateConnectionRequest) return;
            await runExclusiveOnDuckDBInstance(connection, async () => {
               if (isConfigurationFrozen(connection)) return;
               if (
                  !isUpdateConnectionRequest &&
                  (await isDatabaseAttached(connection, name))
               ) {
                  return;
               }
               await attachDuckLake(
                  connection,
                  name,
                  metadata.apiConnection.ducklakeConnection!,
                  {
                     origin,
                     managed: metadata.apiConnection.managed === true,
                     extractSchemas: (metadata.apiConnection as HeldConnection)
                        .extractSchemas,
                  },
               );
               if (metadata.apiConnection.managed === true) {
                  await setManagedSearchPath(connection, name);
               }
            });
         })();
         // Evicted on failure, so a transient one is retried by the next
         // lookup. Every lookup that joined this attach fails with it (one
         // transient failure fails each concurrent first lookup, once); that
         // is the price of never running two attaches at once.
         attach.catch((error: unknown) => {
            if (duckLakeAttaches.get(connection) === attach) {
               duckLakeAttaches.delete(connection);
            }
            logger.warn(
               "DuckLake attach failed; the lookups sharing it fail, and the next lookup attaches again",
               {
                  code: DUCKLAKE_ATTACH_FAILED,
                  connection: name,
                  origin,
                  instance: duckDBInstanceId(connection),
                  ...duckDBErrorLogFields(error, (s) =>
                     redactSecrets(s, "operator"),
                  ),
               },
            );
         });
         duckLakeAttaches.set(connection, attach);
      }
      return attach;
   }

   /**
    * A lookup of a DuckLake connection on a locked instance: check the catalog
    * is still there (once per instance, see {@link checkedDuckLakeCatalogs}),
    * and join the instance's setup on first use.
    *
    * A locked instance cannot ATTACH, so a catalog missing from it is never
    * coming back on that instance. Once this connection and its destination's
    * session pool are the instance's only holders, it is closed with every
    * member and dropped from the cache, so the next lookup opens
    * a fresh instance and attaches. While another holder (a draining
    * generation's connection) keeps the instance open, a reopen would only
    * join it again, so the connection is kept and this lookup fails with
    * {@link DuckLakeCatalogUnavailableError}, which a routed query answers
    * live. A lookup that reopens looks up again onto the fresh instance
    * ({@link resolveDuckDB}), so it succeeds. The loss is logged once per
    * instance, and `onDuckDBReopened` is called once per instance, when it
    * is reopened.
    */
   async function verifyLockedDuckLake(
      connection: DuckLakeConnection,
      name: string,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<void> {
      if (!duckLakeCatalogChecked(connection, name)) {
         const attached = await aliasAttachedOnInstance(connection, name);
         if (attached === false) {
            // Throws while another holder keeps the instance; otherwise the
            // connection is reopened, and the caller looks up again.
            evictDuckDB(connection, name, "catalog_missing");
            return;
         }
         // A check that failed says nothing, so it is not cached.
         if (attached === true) markDuckLakeCatalogChecked(connection, name);
      }
      if (managedSearchPathSet.has(connection)) return;
      managedSearchPathSet.add(connection);
      // A connection joining the locked instance renews the instance's
      // storage secret as the attaching one did.
      const renew = instanceSecretRenewers.get(
         duckDBInstanceOf(connection) ?? {},
      );
      if (renew) {
         connection.setStorageSecretRenewer(() => renew(connection));
      }
      // The search path is per session, and allowed after the lock: a joining
      // connection sets its own.
      if (metadata.apiConnection.managed === true) {
         await setManagedSearchPath(connection, name);
      }
   }

   /**
    * Close a pool member that will never serve again (its pool retired, or it
    * joined late or failed to join). Never rejects.
    */
   function retirePoolMember(
      member: DuckLakeConnection,
      name: string,
   ): Promise<void> {
      return retireEvictedDuckDBConnection(
         malloyConfig,
         member,
         { connection: name, origin, reason: "pool_member" },
         () => closeOnce(member),
      );
   }

   /**
    * The members of `primary`'s session pool and the one it is joining: the
    * holders of its instance that are this destination's own.
    */
   function poolHoldersOf(
      name: string,
      primary: DuckLakeConnection,
   ): DuckLakeConnection[] {
      const pool = duckLakePools.get(name);
      if (!pool || pool.primary !== primary) return [];
      return [...pool.members, ...(duckLakeJoining.get(name) ?? [])];
   }

   /**
    * Retire `primary`'s session pool: drop its reservations, close every
    * member but the primary (the caller's), and wait out a join in flight,
    * which closes its own member.
    */
   function evictDuckLakePool(
      name: string,
      primary: DuckLakeConnection,
   ): Promise<void>[] {
      const pool = duckLakePools.get(name);
      if (!pool || pool.primary !== primary) return [];
      duckLakePools.delete(name);
      const { members, joinSettled } = pool.retire();
      return [
         ...members
            .filter((member) => member !== primary)
            .map((member) => retirePoolMember(member, name)),
         joinSettled,
      ];
   }

   /** Retires a dead instance's pools at its death, so no lookup reaches one and no join between two members opens the replacement unlocked. */
   function retirePoolsOnDeath(dead: DuckDBActiveInstance): void {
      for (const [name, pool] of duckLakePools) {
         if (invalidatedInstanceOf(pool.primary) !== dead) continue;
         const retired = Promise.all(
            evictDuckLakePool(name, pool.primary),
         ).then(() => {
            evictions.delete(retired);
         });
         evictions.add(retired);
      }
   }

   /**
    * Join `member`, a new session built like `primary`, to `primary`'s locked
    * instance, as a draining generation's connection joins: it must land on
    * that instance (never open another), find the catalog there, take the
    * instance's storage-secret renewer, and set its own search path. A
    * catalog missing here fails this join only: the next lookup's check on
    * the primary decides on eviction.
    */
   async function joinPoolMember(
      member: DuckLakeConnection,
      primary: DuckLakeConnection,
      name: string,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<void> {
      // Its constructor began the open (the native connect); wait it out so
      // the member's first read does not pay it, and a failed open fails it.
      const internals = member as unknown as {
         connecting?: Promise<unknown>;
         setupError?: Error;
      };
      await internals.connecting;
      if (internals.setupError) throw internals.setupError;
      const instance = duckDBInstanceOf(member);
      if (
         instance === undefined ||
         instance !== duckDBInstanceOf(primary) ||
         !isConfigurationFrozen(member)
      ) {
         throw new Error(
            `A session of storage destination "${name}" opened a DuckDB instance other than its pool's`,
         );
      }
      // The catalog check is the instance's (checkedDuckLakeCatalogs), made by
      // a lookup's check on the primary. A member joins only an instance that
      // check found the catalog on: one found missing, or dropped since a
      // read lost it, fails this join only, and the next lookup's check on
      // the primary decides between reopening and serving on.
      if (!duckLakeCatalogChecked(member, name)) {
         throw new DuckLakeCatalogUnavailableError(name);
      }
      managedSearchPathSet.add(member);
      const renew = instanceSecretRenewers.get(instance);
      if (renew) member.setStorageSecretRenewer(() => renew(member));
      if (metadata.apiConnection.managed === true) {
         await setManagedSearchPath(member, name);
      }
      // A lookup hands the member out with nothing awaited after pick(), so its session is set up here.
      await prepareDuckDBSession(member, name, metadata);
      // A death or eviction during the awaits above: the member never serves.
      if (
         invalidatedInstanceOf(member) ||
         invalidatedInstanceOf(primary) ||
         evictedDuckDBs.has(primary)
      ) {
         throw new DuckDBInstanceReplacingError();
      }
   }

   /** A session pool for the destination `primary` serves. */
   function createDuckLakePool(
      name: string,
      metadata: EnvironmentConnectionMetadata,
      primary: DuckLakeConnection,
   ): DestinationSessionPool<DuckLakeConnection> {
      const entry = assembled.pojo.connections[name];
      stopWatchingDeaths ??= onDuckDBInstanceDead(retirePoolsOnDeath);
      return new DestinationSessionPool<DuckLakeConnection>(primary, poolSize, {
         join: async () => {
            const member = inIsolationScope(
               name,
               () =>
                  buildDuckDBConnection(metadata, entry) as DuckLakeConnection,
            );
            ownDuckDBConnection(malloyConfig, member);
            let joining = duckLakeJoining.get(name);
            if (!joining) {
               joining = new Set();
               duckLakeJoining.set(name, joining);
            }
            joining.add(member);
            try {
               await joinPoolMember(member, primary, name, metadata);
               return member;
            } catch (error) {
               const killer = duckDBKillerOf(error);
               if (killer && !joinsKilled.has(name)) {
                  joinsKilled.add(name);
                  logger.error(
                     "A storage destination session's join killed its DuckDB instance; no session of the destination joins again",
                     {
                        code: "destination_session_join_killed_instance",
                        connection: name,
                        instance: duckDBInstanceId(
                           primary,
                           invalidatedInstanceOf(primary)?.instance,
                        ),
                        ...fatalLogFields(killer),
                     },
                  );
               }
               await retirePoolMember(member, name);
               throw error;
            } finally {
               joining.delete(member);
            }
         },
         discard: (member) => retirePoolMember(member, name),
         joinFailed: (error) =>
            logger.warn(
               "A storage destination session failed to join; reads use the sessions it has, and a later lookup joins again",
               {
                  connection: name,
                  instance: duckDBInstanceId(
                     primary,
                     invalidatedInstanceOf(primary)?.instance,
                  ),
                  ...duckDBErrorLogFields(error, (s) =>
                     redactSecrets(s, "operator"),
                  ),
               },
            ),
         inFlight: duckDBCallsInFlight,
         onEnter: onDuckDBCallStart,
      });
   }

   /**
    * Join `name`'s missing pool members in the background, once a lookup has
    * checked the catalog on its primary's locked instance and set its session
    * up: a member joining earlier would miss the lock's setup, or join an
    * instance whose catalog nobody has confirmed.
    */
   function fillDuckLakePool(name: string): void {
      if (joinsKilled.has(name)) return;
      const pool = duckLakePools.get(name);
      if (
         pool &&
         isConfigurationFrozen(pool.primary) &&
         duckLakeCatalogChecked(pool.primary, name)
      ) {
         pool.fill();
      }
   }

   /**
    * Evict a cached DuckDB connection, so the caller looks up again
    * ({@link resolveDuckDB}), as it does for one a concurrent lookup already
    * evicted. `catalog_missing` ({@link verifyLockedDuckLake} found `name`
    * missing) throws while a holder outside its pool keeps the instance, since
    * a reopen would only join it again. `invalidated` is a fatal error's death,
    * which closed the instance's wrappers, so a reopen waits only for
    * statements still in flight to drain. `draining` is a wrapper that never
    * bound an instance (its open was refused while the dead one drained), so
    * the death it follows was already reported. The whole session pool goes
    * with its primary, whatever the reason.
    */
   function evictDuckDB(
      connection: DuckDBConnection,
      name: string,
      reason: DuckDBEviction,
   ): void {
      if (evictedDuckDBs.has(connection)) return;
      const dead = invalidatedInstanceOf(connection)?.instance;
      // A draining wrapper bound none: its lookup would name the replacement's.
      const instanceId =
         reason === "draining" ? undefined : duckDBInstanceId(connection, dead);
      const instanceKey =
         reason === "catalog_missing"
            ? duckLakeInstanceKey(connection)
            : reason === "invalidated"
              ? dead
              : undefined;
      if (reason === "catalog_missing") {
         const first = noteDuckLakeCatalogMissing(connection, name);
         const context = {
            code: DUCKLAKE_CATALOG_UNAVAILABLE,
            connection: name,
            origin,
            instance: duckDBInstanceId(connection),
         };
         // A destination's own pool holds the instance too; only a holder outside
         // it (a draining generation's connection) keeps the reopen waiting.
         if (
            duckDBInstanceHasHoldersOutside(
               connection,
               connection instanceof DuckLakeConnection
                  ? poolHoldersOf(name, connection)
                  : [],
            )
         ) {
            if (first) {
               logger.error(
                  "DuckLake catalog is missing from its locked DuckDB instance; the connection reopens once the instance's other holders are released",
                  context,
               );
            }
            throw new DuckLakeCatalogUnavailableError(name);
         }
         if (first) {
            logger.error(
               "DuckLake catalog is missing from its locked DuckDB instance; reopening the connection",
               context,
            );
         } else {
            logger.info(
               "Reopening a DuckLake connection whose instance lost its catalog, now that it is the instance's only holder",
               context,
            );
         }
      }
      if (duckDBCurrent.get(name) === connection) {
         duckDBCache.delete(name);
         duckDBCurrent.delete(name);
      }
      duckLakeAttaches.delete(connection);
      evictedDuckDBs.set(connection, reason);
      // Released here, so the generation's release has nothing left for it.
      const eviction = Promise.all([
         retireEvictedDuckDBConnection(
            malloyConfig,
            connection,
            { connection: name, origin, reason, instance: instanceId },
            () => closeOnce(connection),
         ),
         ...(connection instanceof DuckLakeConnection
            ? evictDuckLakePool(name, connection)
            : []),
      ]).then(() => {
         evictions.delete(eviction);
      });
      evictions.add(eviction);
      duckDBClosing.set(connection, eviction);
      if (instanceKey && !reportedDeadInstances.has(instanceKey)) {
         reportedDeadInstances.add(instanceKey);
         onDuckDBReopened?.(name);
      }
   }

   /** The one wrapper for `name`, built on its first lookup and owned by this generation. */
   function cachedDuckDB(
      name: string,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<DuckDBConnection> {
      let connectionPromise = duckDBCache.get(name);
      if (!connectionPromise) {
         // Every build, a rebuild after an eviction too, opens in this environment's isolation scope.
         const built = inIsolationScope(name, () =>
            buildDuckDBConnection(metadata, assembled.pojo.connections[name]),
         );
         ownDuckDBConnection(malloyConfig, built);
         connectionPromise = Promise.resolve(built);
         duckDBCache.set(name, connectionPromise);
         duckDBCurrent.set(name, built);
      }
      return connectionPromise;
   }

   /**
    * A DuckDB connection's session setup, run on every lookup and returning at
    * once on a pinned or locked one: the extension pin, and for a networked
    * instance the lock before any caller or model SQL reaches it (Malloy locks
    * the sandboxed and local tiers itself, duckdb_lockdown.ts).
    */
   async function prepareDuckDBSession(
      connection: DuckDBConnection,
      name: string,
      metadata: EnvironmentConnectionMetadata | undefined,
   ): Promise<void> {
      await applyExtensionSessionSettings(connection);
      if (isLockedByOptions(connection)) return;
      // A `duckdb` connection with attached databases still reads its
      // environment's local files, relative ones included; a DuckLake catalog
      // reads only its data path.
      const localRoot =
         metadata &&
         !metadata.isDuckLake &&
         metadata.attachedDatabases.length > 0
            ? metadata.workingDirectory
            : undefined;
      const relative = localRoot
         ? relativeReadEntries(localRoot)
         : { directories: [], files: [] };
      await lockDownDuckDBSession(connection, {
         ...(metadata?.apiConnection.type === "motherduck"
            ? { motherDuck: name }
            : {}),
         // A destination's read log is turned on before the lock, which
         // refuses it after: every session of the instance logs to it.
         ...(origin === "storage-destination" && storageReadStatsEnabled()
            ? {
                 beforeLock: async () => {
                    await enableStorageReadLogging(connection, name);
                 },
              }
            : {}),
         allow: localRoot ? [localRoot, ...relative.directories] : [],
         // Its own database file, which checkpoints write.
         paths: [
            ...(metadata?.databasePath
               ? [metadata.databasePath, `${metadata.databasePath}.wal`]
               : []),
            ...relative.files,
         ],
      });
   }

   /**
    * The DuckDB-backed connection for `name`, after `prepare` (its attach, and
    * for DuckLake the catalog check) and its session setup. A lookup whose
    * connection was evicted, by its own check or a concurrent lookup's (a step
    * failing on the closed connection, or passing just before the close), or
    * whose instance died, looks up once more, onto a fresh instance, rather
    * than fail or return a closed connection. Concurrent lookups converge on
    * one fresh wrapper through the cache. The package sandbox (package.ts)
    * keeps its own loop: its wrapper lives in the package's closure, not here.
    */
   async function resolveDuckDB(
      name: string,
      metadata: EnvironmentConnectionMetadata,
      prepare: (connection: DuckDBConnection) => Promise<void>,
   ): Promise<DuckDBConnection> {
      const owner =
         origin === "storage-destination" ? "destination" : "environment";
      let crashKey = setupCrashKeys.get(name);
      if (crashKey === undefined) {
         crashKey = setupCrashKey(
            { owner, root: environmentPath, connection: name },
            attachmentDigest(metadata.apiConnection),
         );
         setupCrashKeys.set(name, crashKey);
      }
      const latchKey = crashKey;
      // The refusal for a setup whose own statement crashed its engine: latched, so no retry and no next request runs it on a fresh instance.
      const setupCrash = (killer?: Error) => {
         if (killer) {
            latchSetupCrash(
               latchKey,
               {
                  owner,
                  root: environmentPath,
                  connection: name,
                  kind: metadata.apiConnection.type ?? "unknown",
               },
               killer,
            );
         }
         return setupCrashOf(latchKey);
      };
      for (let attempt = 0; ; attempt++) {
         // Before a wrapper is built, so a latched crash builds no instance; ConnectionSetupCrashedError says what clears it.
         const latched = setupCrash();
         if (latched) throw latched;
         const connection = await cachedDuckDB(name, metadata);
         if (mustEvictDuckDBConnection(connection)) {
            evictDuckDB(
               connection,
               name,
               invalidatedInstanceOf(connection) ? "invalidated" : "draining",
            );
         } else {
            const refusal = await heldDownRefusal(connection);
            if (refusal) throw refusal;
            // A fresh wrapper's open settles in that await, so it is judged only now; its replacement waits out the drain on its own lookup.
            if (mustEvictDuckDBConnection(connection)) {
               const died = invalidatedInstanceOf(connection) !== undefined;
               evictDuckDB(connection, name, died ? "invalidated" : "draining");
               // A death during the open retries once onto a fresh instance, as a death in a step does; a drain keeps its refusal.
               if (!died || attempt > 0)
                  throw new DuckDBInstanceReplacingError();
               await duckDBClosing.get(connection);
               continue;
            }
            // A crash latched while this wrapper opened: no step runs on a second instance.
            const crashedMeanwhile = setupCrash();
            if (crashedMeanwhile) throw crashedMeanwhile;
            const step = watchDuckDBKillers(
               async () => {
                  await prepare(connection);
                  // An evicted wrapper is closing, so its session setup would only fail on it and hide why it was evicted.
                  if (!evictedDuckDBs.has(connection)) {
                     await prepareDuckDBSession(connection, name, metadata);
                  }
               },
               // Latched the moment the killer is marked, so a concurrent lookup never builds another instance to crash.
               (killer) => setupCrash(killer),
            );
            try {
               await step.done;
            } catch (error) {
               // A death inside a step is answered as one before it.
               if (invalidatedInstanceOf(connection)) {
                  evictDuckDB(connection, name, "invalidated");
               }
               // The step's own statement killed it (or a concurrent lookup's did): a retry would rerun it on a fresh instance, and so would the next request.
               const crashed = setupCrash(step.killer());
               if (crashed) throw crashed;
               if (
                  attempt === 0 &&
                  evictedDuckDBs.has(connection) &&
                  !(error instanceof DuckLakeCatalogUnavailableError)
               ) {
                  await duckDBClosing.get(connection);
                  continue;
               }
               if (evictedDuckDBs.get(connection) === "invalidated") {
                  throw new DuckDBInstanceReplacingError();
               }
               throw error;
            }
            // A death inside a step that swallowed it (a failed check says nothing).
            if (invalidatedInstanceOf(connection)) {
               evictDuckDB(connection, name, "invalidated");
            }
            // A killer the step swallowed counts too: its statement, not the caller's, crashed DuckDB.
            const swallowed = setupCrash(step.killer());
            if (swallowed) throw swallowed;
         }
         const evicted = evictedDuckDBs.get(connection);
         if (!evicted) {
            // A lookup on a released generation (a model still holding it)
            // gets a lone session, as before pools: nothing would close more.
            if (
               poolSize <= 1 ||
               poolsReleased ||
               !(connection instanceof DuckLakeConnection)
            ) {
               return connection;
            }
            // Picked here, inside the retry loop and so after the primary's
            // check, and handed out only through the wrapped lookup below,
            // which records it as managed before its first statement.
            let pool = duckLakePools.get(name);
            if (!pool || pool.primary !== connection) {
               pool = createDuckLakePool(name, metadata, connection);
               duckLakePools.set(name, pool);
            }
            fillDuckLakePool(name);
            return pool.pick();
         }
         if (attempt > 0) {
            throw evicted === "catalog_missing"
               ? new DuckLakeCatalogUnavailableError(name)
               : new DuckDBInstanceReplacingError();
         }
         await duckDBClosing.get(connection);
      }
   }

   // Every entry Malloy builds with its `duckdb` factory: plain, motherduck and
   // Azure-attached DuckDB, and a `ducklake` one too, so its branch comes first.
   const isMalloyDuckDB = (name: string | undefined): boolean =>
      name !== undefined &&
      buildsWithMalloyDuckDB(assembled.pojo.connections[name]);

   // A DuckDB default is looked up by name, so it gets the wrapper a named lookup gets.
   const defaultDuckDBName = isMalloyDuckDB(defaultConnectionName)
      ? defaultConnectionName
      : undefined;
   // So is a Postgres default: looked up with no name it would otherwise fall
   // through to the registry's unpooled PostgresConnection, outside the
   // session broker, and every Postgres session goes through the broker.
   const defaultPostgresName =
      defaultConnectionName !== undefined &&
      assembled.metadata.get(defaultConnectionName)?.apiConnection.type ===
         POSTGRES.type
         ? defaultConnectionName
         : undefined;
   // And a SQL Server default, which would otherwise get the registry's
   // connection and the driver's own pool, outside the session broker.
   const defaultSqlServerName =
      defaultConnectionName !== undefined &&
      assembled.metadata.get(defaultConnectionName)?.apiConnection.type ===
         SQLSERVER.type
         ? defaultConnectionName
         : undefined;

   malloyConfig.wrapConnections(
      (base: LookupConnection<Connection>): LookupConnection<Connection> => {
         const resolveConnection = async (
            name: string | undefined,
            metadata: EnvironmentConnectionMetadata | undefined,
         ): Promise<Connection> => {
            if (metadata?.isDuckLake) {
               // Before anything opens: `SHOW DATABASES` lists DuckDB's own catalogs, so the attached check would pass a reserved name.
               assertAttachableCatalogName(name!);
               return resolveDuckDB(name!, metadata, async (connection) => {
                  await attachDuckLakeOnce(
                     connection as DuckLakeConnection,
                     name!,
                     metadata,
                  );
                  if (isConfigurationFrozen(connection)) {
                     await verifyLockedDuckLake(
                        connection as DuckLakeConnection,
                        name!,
                        metadata,
                     );
                  }
               });
            }

            if (metadata?.proxy) {
               let connectionPromise = proxyConnectionCache.get(name!);
               if (!connectionPromise) {
                  const connType = metadata.apiConnection.type;
                  if (connType !== "postgres") {
                     throw new Error(
                        `SSH proxy is not yet supported for connection type '${connType}'. ` +
                           `Only 'postgres' is implemented.`,
                     );
                  }
                  // Defense in depth: validateConnectionShape already requires
                  // host and port at config load.
                  const pgConfig = metadata.apiConnection.postgresConnection;
                  if (!pgConfig?.host || !pgConfig?.port) {
                     throw new Error(
                        `SSH proxy for connection '${name}' requires explicit host and ` +
                           `port on the postgres connection; the connectionString form ` +
                           `is not supported with a proxy.`,
                     );
                  }
                  connectionPromise = (async () => {
                     const endpoint = await openTunnel(metadata.proxy!, {
                        host: pgConfig.host!,
                        port: pgConfig.port!,
                     });
                     try {
                        const connection = buildProxiedPostgresConnection(
                           metadata,
                           endpoint,
                        );
                        // Registered only after the build succeeds, so a failed
                        // build leaves no orphaned tunnel in proxyEndpoints.
                        proxyEndpoints.set(name!, endpoint);
                        // A dead tunnel is evicted so the next lookup dials a
                        // fresh one; the identity check skips a superseded entry.
                        endpoint.onClose((cause) => {
                           if (
                              proxyConnectionCache.get(name!) !==
                              connectionPromise
                           ) {
                              return;
                           }
                           proxyConnectionCache.delete(name!);
                           proxyEndpoints.delete(name!);
                           logger.info(
                              "SSH tunnel died; rebuilding on the next query",
                              { connection: name, error: cause?.message },
                           );
                           const eviction = Promise.allSettled([
                              closeOnce(connection).catch((error) =>
                                 logger.warn(
                                    "Failed to close evicted proxied connection",
                                    { connection: name, error },
                                 ),
                              ),
                              endpoint.close(),
                           ]).then(() => {
                              evictions.delete(eviction);
                           });
                           evictions.add(eviction);
                        });
                        return connection;
                     } catch (err) {
                        await endpoint.close().catch(() => {});
                        throw err;
                     }
                  })();
                  // Evict a rejected build so a transient SSH failure is retried.
                  connectionPromise.catch(() => {
                     if (
                        proxyConnectionCache.get(name!) === connectionPromise
                     ) {
                        proxyConnectionCache.delete(name!);
                     }
                  });
                  proxyConnectionCache.set(name!, connectionPromise);
               }
               return connectionPromise;
            }

            // Every Snowflake connection, password or key pair, so each reads
            // its rows the same way (snowflake_connection.ts).
            if (metadata?.apiConnection.type === "snowflake") {
               let connectionPromise = snowflakeConnectionCache.get(name!);
               if (!connectionPromise) {
                  connectionPromise = Promise.resolve(
                     buildSnowflakeConnection(
                        name!,
                        metadata.apiConnection.snowflakeConnection,
                     ),
                  );
                  snowflakeConnectionCache.set(name!, connectionPromise);
               }
               return connectionPromise;
            }

            // Plain, motherduck and Azure-attached DuckDB: every entry Malloy
            // would build with its `duckdb` factory.
            if (metadata && isMalloyDuckDB(name)) {
               return resolveDuckDB(name!, metadata, (connection) =>
                  attachOnce(connection, metadata),
               );
            }

            // Plain (non-proxied) Postgres, which would otherwise fall through
            // to the registry's unpooled PostgresConnection.
            if (metadata?.apiConnection.type === "postgres") {
               let connectionPromise = postgresConnectionCache.get(name!);
               if (!connectionPromise) {
                  connectionPromise = Promise.resolve(
                     buildEnvironmentPostgresConnection(metadata),
                  );
                  postgresConnectionCache.set(name!, connectionPromise);
                  // Evict a rejected build so a later lookup can retry.
                  connectionPromise.catch(() => {
                     if (
                        postgresConnectionCache.get(name!) === connectionPromise
                     ) {
                        postgresConnectionCache.delete(name!);
                     }
                  });
               }
               const connection = await connectionPromise;
               await attachOnce(connection, metadata);
               return connection;
            }

            // SQL Server, which would otherwise fall through to the registry's
            // connection and its own mssql pool, outside the broker.
            if (metadata?.apiConnection.type === SQLSERVER.type) {
               let connectionPromise = sqlserverConnectionCache.get(name!);
               if (!connectionPromise) {
                  connectionPromise = (async () =>
                     buildEnvironmentSqlServerConnection(
                        name!,
                        assembled.pojo.connections[name!] as Record<
                           string,
                           unknown
                        >,
                        metadata.apiConnection,
                        {
                           probe: metadata.probe === true,
                           ...(metadata.environmentName !== undefined
                              ? { environment: metadata.environmentName }
                              : {}),
                        },
                     ))();
                  sqlserverConnectionCache.set(name!, connectionPromise);
                  // Evict a rejected build so a later lookup can retry.
                  connectionPromise.catch(() => {
                     if (
                        sqlserverConnectionCache.get(name!) ===
                        connectionPromise
                     ) {
                        sqlserverConnectionCache.delete(name!);
                     }
                  });
               }
               const connection = await connectionPromise;
               await attachOnce(connection, metadata);
               return connection;
            }

            // resolveDuckDB takes every configured DuckDB entry; scoped anyway, so one never opens unscoped.
            const connection = await inIsolationScope(name, () =>
               base.lookupConnection(name),
            );
            if (metadata?.apiConnection.type === "bigquery") {
               guardBigQueryTruncation(connection);
               extendBigQueryRequestTimeout(connection);
            }
            if (connection instanceof MySQLConnection) {
               guardMySQLSessionSetup(connection, name ?? "", (message) =>
                  redactTestFailure(message, metadata?.apiConnection ?? {}),
               );
            }
            if (metadata) {
               await attachOnce(connection, metadata);
            }
            // A DuckDB the registry yields anyway never leaves a lookup unpinned and unlocked.
            if (isDuckDBConnection(connection)) {
               await prepareDuckDBSession(connection, name ?? "", metadata);
            }
            return connection;
         };

         return {
            lookupConnection: async (
               requested?: string,
            ): Promise<Connection> => {
               const name =
                  requested ??
                  defaultDuckDBName ??
                  defaultPostgresName ??
                  defaultSqlServerName;
               const metadata = getMetadataForLookup(assembled.metadata, name);
               // A lookup naming none is the first configured connection's,
               // so it is refused as that one's is.
               const opened = name ?? defaultConnectionName;
               refuseUnreadableSecret(
                  opened,
                  getMetadataForLookup(assembled.metadata, opened)
                     ?.apiConnection,
               );
               let connection: Connection;
               try {
                  connection = await resolveConnection(name, metadata);
               } catch (error) {
                  // A cached model can name a connection deleted since it
                  // loaded. Raise the typed error so the query answers 424
                  // CONNECTION_NOT_FOUND rather than a 400. Checked only after
                  // the lookup fails, so names Malloy resolves still resolve.
                  if (
                     name !== undefined &&
                     !Object.hasOwn(assembled.pojo.connections, name)
                  ) {
                     throw new UnconfiguredConnectionError(name, {
                        cause: error,
                        known: Object.keys(assembled.pojo.connections),
                     });
                  }
                  if (metadata?.apiConnection.type === PUBLISHER.type) {
                     const refused = refusedProxyCredentials(name!, error);
                     if (refused) throw refused;
                  }
                  throw redactLookupFailure(error, metadata?.apiConnection);
               }
               // Every resolution branch exits here, so the fingerprint applies
               // whichever branch produced the connection, including one that
               // does not attach. (The per-package sandbox is pinned in
               // package.ts.)
               // Its configured type, and whether it is `managed`, which a
               // build's eligibility reads (a dialect does not tell DuckDB
               // from DuckLake, nor a managed catalog from another).
               return withConfiguredIdentity(connection, metadata);
            },
         };
      },
   );

   // Every configured Postgres or SQL Server connection joins the broker
   // before its first use, so /status lists it from load. No session opens
   // until a statement asks for one.
   const declarations: (() => Promise<void>)[] = [];
   if (origin === "connection" && !probe) {
      for (const [name, metadata] of assembled.metadata) {
         // Its lookup refuses it (ConnectionSecretUnreadableError).
         if (unreadableSecretField(metadata.apiConnection) !== undefined) {
            continue;
         }
         if (metadata.apiConnection.type === SQLSERVER.type) {
            // The connection a lookup will use, built now and joined.
            try {
               const connection = buildEnvironmentSqlServerConnection(
                  name,
                  assembled.pojo.connections[name] as Record<string, unknown>,
                  metadata.apiConnection,
                  environmentName !== undefined
                     ? { environment: environmentName }
                     : {},
               );
               connection.brokeredPool().declare();
               sqlserverConnectionCache.set(name, Promise.resolve(connection));
            } catch {
               // Its lookup builds it again and reports what is wrong.
            }
            continue;
         }
         const pg = metadata.apiConnection.postgresConnection;
         if (metadata.apiConnection.type !== POSTGRES.type || !pg) continue;
         if (metadata.proxy) {
            const poolSizes = connectionPoolSizes(metadata.apiConnection);
            declarations.push(
               declarePostgresConnection({
                  connectionName: name,
                  ...(environmentName !== undefined
                     ? { environment: environmentName }
                     : {}),
                  ...(poolSizes ? { poolSizes } : {}),
               }),
            );
            continue;
         }
         // The connection a lookup will use, built now and registered.
         try {
            const connection = buildEnvironmentPostgresConnection(metadata);
            postgresConnectionCache.set(name, Promise.resolve(connection));
            void connection.getPool().catch(() => undefined);
         } catch {
            // Its lookup builds it again and reports what is wrong.
         }
      }
   }

   return {
      malloyConfig,
      apiConnections: assembled.apiConnections,
      retire: () => {
         retired = true;
      },
      releaseConnections: async () => {
         await Promise.all(
            declarations.splice(0).map((withdraw) => withdraw()),
         );
         if (origin === "storage-destination") {
            forgetDestinationSessions(environmentPath, malloyConfig);
         }
         // Every pool's epoch moves on, so a join in flight closes its own
         // member, and every member (the primary is in duckDBCache) closes.
         stopWatchingDeaths?.();
         stopWatchingDeaths = undefined;
         poolsReleased = true;
         const poolCloses = [...duckLakePools.values()].flatMap((pool) => {
            const { members, joinSettled } = pool.retire();
            return [
               ...members
                  .filter((member) => member !== pool.primary)
                  .map((member) => closeOnce(member)),
               joinSettled,
            ];
         });
         duckLakePools.clear();
         const wrapperPromises: Promise<Connection>[] = [
            ...duckDBCache.values(),
            ...snowflakeConnectionCache.values(),
            ...proxyConnectionCache.values(),
            ...postgresConnectionCache.values(),
            ...sqlserverConnectionCache.values(),
         ];
         const close = async (promise: Promise<Connection>) => {
            await closeOnce(await promise);
         };
         const closeResults = await Promise.allSettled([
            malloyConfig.shutdown("close"),
            ...wrapperPromises.map(close),
            ...poolCloses,
            ...evictions,
         ]);
         // A lookup that waited on an eviction rebuilds into this generation once it settles, after the snapshot above.
         closeResults.push(
            ...(await Promise.allSettled(
               [...duckDBCache.values()]
                  .filter((promise) => !wrapperPromises.includes(promise))
                  .map(close),
            )),
         );
         // Every DuckDB connection this generation created is closed now, so
         // free each native database as soon as its last query settles.
         hardCloseOwnedDuckDBConnections(malloyConfig);
         // Tunnels close only after the builds above settle: an in-flight
         // openProxy registers its endpoint inside that promise, and the tunnel
         // must stay up while the DB connections drain.
         const endpointResults = await Promise.allSettled(
            [...proxyEndpoints.values()].map((ep) => ep.close()),
         );
         duckDBCache.clear();
         duckDBCurrent.clear();
         snowflakeConnectionCache.clear();
         proxyConnectionCache.clear();
         postgresConnectionCache.clear();
         sqlserverConnectionCache.clear();
         proxyEndpoints.clear();

         const failures = [...closeResults, ...endpointResults].filter(
            (result): result is PromiseRejectedResult =>
               result.status === "rejected",
         );
         // Logged individually: callers that just log the AggregateError would
         // lose per-branch detail.
         for (const failure of failures) {
            logger.error("Failed to release environment connection", {
               error: failure.reason,
            });
         }
         if (failures.length > 0) {
            throw new AggregateError(
               failures.map((failure) => failure.reason),
               "Failed to release one or more environment connections",
            );
         }
      },
   };
}

// Most attached-database probes below only confirm the attach or secret exists;
// they do not exercise its credentials.
async function testDuckDBConnection(
   duckdbConnection: DuckDBConnection,
   connectionConfig: InternalConnection,
): Promise<void> {
   try {
      await duckdbConnection.runSQL("SELECT 1 AS test");
      logger.info(
         `DuckDB base connection test passed for: ${connectionConfig.name}`,
      );
   } catch (error) {
      throw new Error(
         `DuckDB base connection test failed: ${(error as Error).message}`,
      );
   }

   const attachedDatabases =
      connectionConfig.duckdbConnection?.attachedDatabases;
   if (!attachedDatabases || attachedDatabases.length === 0) {
      return;
   }

   const failedAttachments: string[] = [];

   for (const attachedDb of attachedDatabases) {
      if (!attachedDb.name) {
         continue;
      }

      try {
         const attached = connectionDialectOf(attachedDb.type)?.attached;
         if (attached) {
            await attached.test(duckdbConnection, attachedDb.name);
            continue;
         }
         switch (attachedDb.type) {
            case "gcs": {
               await runInternalSQL(
                  duckdbConnection,
                  `SELECT name FROM duckdb_secrets() WHERE name LIKE '%${escapeSQL(attachedDb.name)}%' LIMIT 1`,
               );
               logger.info(
                  `Cloud storage credentials test passed: ${attachedDb.name}`,
               );
               break;
            }
            case "s3": {
               await runInternalSQL(
                  duckdbConnection,
                  `SELECT name FROM duckdb_secrets() WHERE name LIKE '%${escapeSQL(attachedDb.name)}%' LIMIT 1`,
               );
               logger.info(
                  `Cloud storage credentials test passed: ${attachedDb.name}`,
               );
               break;
            }
            case "azure": {
               const azureConfig = attachedDb.azureConnection;
               if (azureConfig?.authType === "sas_token") {
                  if (!azureConfig.sasUrl) {
                     throw new Error(
                        `Azure SAS token URL is missing for: ${attachedDb.name}`,
                     );
                  }
                  logger.info(
                     `Azure SAS token URL present for: ${attachedDb.name}`,
                  );
               } else {
                  await runInternalSQL(
                     duckdbConnection,
                     `SELECT name FROM duckdb_secrets() WHERE name LIKE '%${escapeSQL(attachedDb.name)}%' LIMIT 1`,
                  );
                  logger.info(
                     `Azure SPN credentials test passed: ${attachedDb.name}`,
                  );
               }
               break;
            }
            default: {
               logger.warn(
                  `Unknown attached database type: ${attachedDb.type}`,
               );
            }
         }
      } catch (error) {
         const errorMessage = `Attached database '${attachedDb.name}' (${attachedDb.type}) test failed: ${(error as Error).message}`;
         // A probe after a half-succeeded attach can carry the DSN, so redact
         // (the rethrow is redacted at the testConnectionConfig boundary).
         logger.error(redactSecrets(errorMessage, "operator"));
         failedAttachments.push(errorMessage);
      }
   }

   if (failedAttachments.length > 0) {
      throw new Error(
         `DuckDB connection test failed for attached databases:\n${failedAttachments.join("\n")}`,
      );
   }
}

/**
 * `error` with its message redacted as a connection-test failure is
 * (`redactTestFailure`): the credential values `config` carries, then secret
 * shapes. Opening a connection fails with the driver's text, which an author
 * now reads at the model line, so it gets the test path's treatment. So do its
 * stack and each cause, which a log prints with it. The error objects are
 * kept, so their types and causes still classify the failure; one that cannot
 * be changed (a frozen error) is answered as a masked copy of its type, with
 * its code. Hosts and ports stay readable, as in the test path, since they
 * tell a wrong host from a wrong password.
 */
export function redactLookupFailure(error: unknown, config: unknown): unknown {
   if (!(error instanceof Error) || config === undefined) return error;
   return maskedFailure(error, config, new Map());
}

/** The parts of an error {@link redactLookupFailure} masks. */
const MASKED_PARTS = ["message", "stack", "cause"] as const;

/**
 * `value`, an error or a cause, masked in place; or its masked copy when it
 * cannot be. `seen` maps each object met to what stands for it, so a cause
 * that leads back to its own error ends the walk.
 */
function maskedFailure(
   value: unknown,
   config: unknown,
   seen: Map<object, object>,
): unknown {
   if (typeof value === "string") return redactTestFailure(value, config);
   if (!value || typeof value !== "object") return value;
   const known = seen.get(value);
   if (known) return known;
   const target = canMask(value) ? value : unfrozenCopy(value);
   seen.set(value, target);
   for (const key of MASKED_PARTS) {
      const part = (value as Record<string, unknown>)[key];
      const masked = maskedFailure(part, config, seen);
      if (masked === (target as Record<string, unknown>)[key]) continue;
      // Defined, not assigned: some errors' message is only a getter.
      Object.defineProperty(target, key, {
         value: masked,
         configurable: true,
         writable: true,
         enumerable: false,
      });
   }
   return target;
}

/** Whether each of {@link MASKED_PARTS} of `value` can be redefined. */
function canMask(value: object): boolean {
   return (
      Object.isExtensible(value) &&
      MASKED_PARTS.every(
         (key) =>
            Object.getOwnPropertyDescriptor(value, key)?.configurable !== false,
      )
   );
}

/** A copy of `value`, of its type and with its other own properties. */
function unfrozenCopy(value: object): object {
   const copy: object = value instanceof Error ? new Error() : {};
   Object.setPrototypeOf(copy, Object.getPrototypeOf(value));
   const own = Object.getOwnPropertyDescriptors(value);
   for (const key of Reflect.ownKeys(own)) {
      if ((MASKED_PARTS as readonly PropertyKey[]).includes(key)) continue;
      Object.defineProperty(copy, key, {
         value: (value as Record<PropertyKey, unknown>)[key],
         configurable: true,
         writable: true,
         enumerable: own[key as string].enumerable ?? false,
      });
   }
   return copy;
}

/**
 * Redacts a connection-test failure before it reaches the caller or the log.
 *
 * Two passes, since neither suffices alone. The value pass removes the exact
 * credential strings this request supplied, found by key pattern rather than a
 * field list. The shape pass catches what that cannot: a credential echoed
 * re-encoded, or a secret from somewhere other than this config.
 *
 * Credentials shorter than four characters are left to the shape pass:
 * removing every occurrence of a two-character string would shred the prose.
 */
export function redactTestFailure(message: string, config: unknown): string {
   const secrets = new Set<string>();
   collectConfigSecrets(config, secrets, new WeakSet());
   let redacted = message;
   for (const secret of secrets) {
      redacted = redacted.split(secret).join("***");
      // A driver that echoes the offending SQL shows a quote-carrying secret in
      // its escaped form, so the raw value alone would not match.
      const escaped = escapeSQL(secret);
      if (escaped !== secret) redacted = redacted.split(escaped).join("***");
   }
   return redactSecrets(redacted);
}

/** Collects the credential strings a connection config carries. */
function collectConfigSecrets(
   value: unknown,
   out: Set<string>,
   seen: WeakSet<object>,
): void {
   if (value === null || typeof value !== "object") return;
   // Cycle-guarded: a hydrated config can hold a back-reference, and a
   // RangeError would replace the failure being redacted.
   if (seen.has(value)) return;
   seen.add(value);
   if (Array.isArray(value)) {
      for (const v of value) collectConfigSecrets(v, out, seen);
      return;
   }
   for (const [key, v] of Object.entries(value)) {
      if (
         typeof v === "string" &&
         v.length >= 4 &&
         namesSecretConfigValue(key)
      ) {
         out.add(v);
      } else {
         collectConfigSecrets(v, out, seen);
      }
   }
}

export async function testConnectionConfig(
   connectionConfig: ApiConnection,
): Promise<ApiConnectionStatus> {
   let environmentConfig: EnvironmentMalloyConfig | null = null;
   let testRoot: string | null = null;
   try {
      if (!connectionConfig.name) {
         throw new Error("Connection name is required");
      }

      // Only duckdb/ducklake derive a filename from the name. Defense in depth:
      // the throwaway directory below already contains any write.
      if (
         connectionConfig.type === "duckdb" ||
         connectionConfig.type === "ducklake"
      ) {
         assertSafePackageName(connectionConfig.name);
      }

      // A BigQuery connection with no inline key authenticates through
      // GOOGLE_APPLICATION_CREDENTIALS, whose directory case google-auth
      // reports as a file that does not exist.
      if (
         connectionConfig.type === "bigquery" &&
         !connectionConfig.bigqueryConnection?.serviceAccountKeyJson
      ) {
         assertGoogleCredentialsIsNotADirectory();
      }

      // A fresh temp root (removed in the finally): DuckDB needs a non-empty
      // workingDirectory and opens `<name>.duckdb` there, so the test never
      // touches an operator's own database and concurrent tests of one name
      // cannot clobber each other.
      testRoot = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-conn-test-"),
      );
      // sessionLimit is retired: a test neither reads nor warns about it.
      const { sessionLimit: _probeLimit, ...probed } = connectionConfig;
      // A probe logs in fresh: never lent the live connection's idle session,
      // so the test proves the credentials it was given.
      environmentConfig = buildEnvironmentMalloyConfig(
         [probed],
         testRoot,
         false,
         {
            probe: true,
         },
      );
      const connection =
         await environmentConfig.malloyConfig.connections.lookupConnection(
            connectionConfig.name,
         );

      if (connectionConfig.type === "duckdb") {
         await testDuckDBConnection(
            connection as DuckDBConnection,
            connectionConfig as InternalConnection,
         );
      } else if (connectionConfig.type === "ducklake") {
         const duckConn = connection as DuckDBConnection;
         const attached = await isDatabaseAttached(
            duckConn,
            connectionConfig.name as string,
         );
         if (!attached) {
            throw new Error(
               `DuckLake connection test failed: Error attaching database '${connectionConfig.name}'`,
            );
         }
         await duckConn.runSQL(
            `SELECT schema_name FROM information_schema.schemata WHERE catalog_name = '${connectionConfig.name}' LIMIT 1`,
         );

         logger.info(
            `DuckLake connection test passed: ${connectionConfig.name}`,
         );
      } else {
         await (
            connection as
               | PostgresConnection
               | BigQueryConnection
               | SnowflakeConnection
               | TrinoConnection
               | MySQLConnection
               | SQLServerConnection
         ).test();
      }

      return {
         status: "ok",
         errorMessage: "",
      };
   } catch (error) {
      // The session broker had no session for the probe: this server was
      // busy, not the credentials wrong. Thrown on, so the route answers
      // 503 CONNECTION_POOL_EXHAUSTED with its `pool` and `Retry-After`, as
      // every other route does; the broker logged it already. Its message
      // still carries "has no free database session".
      const refusal = sessionBrokerRefusal(error);
      if (refusal) throw refusal;
      if (error instanceof AxiosError) {
         logAxiosError(error);
      } else {
         // Redacted like the response, stack kept. Operator logs are read more
         // widely than the caller's response, so this exposure is the wider one.
         logger.error("Connection test failed", {
            error: redactTestFailure(
               error instanceof Error
                  ? (error.stack ?? error.message)
                  : String(error),
               connectionConfig,
            ),
         });
      }

      return {
         status: "failed",
         // Drivers echo their config (DuckDB DSNs, SSH private keys and
         // passphrases, warehouse tokens or key JSON), and this message goes to
         // the REST response, which clients log. This is the connection test's
         // only redaction point: failures resolve here, never reaching the
         // controller's catch.
         errorMessage: redactTestFailure(
            error instanceof Error ? error.message : String(error),
            connectionConfig,
         ),
      };
   } finally {
      if (environmentConfig) {
         try {
            await environmentConfig.releaseConnections();
         } catch (closeError) {
            logger.warn("Error releasing temporary connection test config", {
               error: closeError,
            });
         }
      }

      // Wrapped so a cleanup failure never overrides the response.
      if (testRoot) {
         try {
            await fs.rm(testRoot, { recursive: true, force: true });
         } catch (cleanupError) {
            logger.warn("Error cleaning up connection test directory", {
               error:
                  cleanupError instanceof Error
                     ? cleanupError.message
                     : String(cleanupError),
            });
         }
      }
   }
}

/**
 * `connections` with no session a driver opens as it is constructed: a pool
 * that keeps a minimum of sessions (Snowflake's, `poolMin`) starts them at
 * once, which for a digest read would be a login. Its minimum is zero, so
 * constructing it opens nothing; the digest never reads the pool.
 */
function withoutStandingSessions(
   connections: CoreConnectionsPojo["connections"],
): CoreConnectionsPojo["connections"] {
   return Object.fromEntries(
      Object.entries(connections).map(([name, entry]) => [
         name,
         entry && typeof entry === "object" && "poolMin" in entry
            ? { ...entry, poolMin: 0 }
            : entry,
      ]),
   ) as CoreConnectionsPojo["connections"];
}

/**
 * Each of an environment's connections as configured
 * ({@link connectionAsConfigured}), built as its digest is read
 * ({@link connectionDigestReaders}): never opened, attached or tunneled, and
 * closed at once where its driver made a pool. Built once per name, so what
 * is cached against one stays valid while the configuration does. A failure
 * is redacted as a lookup's is ({@link redactLookupFailure}).
 */
export function connectionsAsConfigured(
   assembled: ReturnType<typeof assembleEnvironmentConnections>,
   environmentPath: string,
): (name: string) => Promise<Connection | undefined> {
   const built = new Map<string, Promise<Connection>>();
   const build = async (
      name: string,
      metadata: EnvironmentConnectionMetadata,
   ): Promise<Connection> => {
      const entry = assembled.pojo.connections[name];
      if (buildsWithMalloyDuckDB(entry)) {
         return withConfiguredIdentity(
            duckDBUnopened(metadata, entry as CoreConnectionEntry),
            metadata,
         );
      }
      const connection = metadata.proxy
         ? buildProxiedPostgresConnection(metadata, {
              host: "localhost",
              port: 0,
              close: async () => undefined,
              onClose: () => undefined,
           })
         : await constructUnopened(
              assembled,
              () => unopenedConfig(assembled, environmentPath),
              name,
              metadata,
           );
      withConfiguredIdentity(connection, metadata);
      const digest = await connection.getDigest();
      connection.getDigest = () => digest;
      await connection.close().catch(() => undefined);
      return connection;
   };
   return async (name) => {
      const metadata = assembled.metadata.get(name);
      // A proxy's dialect and digest are its remote's to give.
      if (!metadata) return undefined;
      // As its lookup does: a version's compile from its input contract opens
      // no connection, and its digest without the secret may not be its own.
      refuseUnreadableSecret(name, metadata.apiConnection);
      if (metadata.apiConnection.type === PUBLISHER.type) return undefined;
      let connection = built.get(name);
      if (!connection) {
         connection = build(name, metadata).catch((error: unknown) => {
            throw redactLookupFailure(error, metadata.apiConnection);
         });
         built.set(name, connection);
         connection.catch(() => built.delete(name));
      }
      return connection;
   };
}

/** A config whose lookups construct each connection and open none. */
function unopenedConfig(
   assembled: ReturnType<typeof assembleEnvironmentConnections>,
   environmentPath: string,
): MalloyConfig {
   return new MalloyConfig(
      { connections: withoutStandingSessions(assembled.pojo.connections) },
      {
         config: contextOverlay({ rootDirectory: environmentPath }),
         gcpImpersonation: gcpImpersonationOverlay(),
      },
   );
}

/**
 * `name`'s connection as its lookup constructs it, with nothing opened: a SQL
 * Server one from its own builder, since a plain lookup fills in the driver's
 * defaults, which its digest hashes; any other from an unwrapped lookup.
 */
function constructUnopened(
   assembled: ReturnType<typeof assembleEnvironmentConnections>,
   unwrapped: () => MalloyConfig,
   name: string,
   metadata: EnvironmentConnectionMetadata,
): Promise<Connection> {
   if (metadata.apiConnection.type === SQLSERVER.type) {
      return Promise.resolve(
         buildEnvironmentSqlServerConnection(
            name,
            assembled.pojo.connections[name] as Record<string, unknown>,
            metadata.apiConnection,
         ),
      );
   }
   return unwrapped().connections.lookupConnection(name);
}

/**
 * How each of an environment's connections' digests is read for
 * connection_digest_peers.ts, without opening it: its `fingerprint` from
 * config; a DuckDB-backed one's (plain, MotherDuck, Azure-attached, DuckLake)
 * from the class it is served through, constructed with its open skipped
 * ({@link duckDBDigestUnopened}); any other from the driver's own
 * `getDigest()` on a connection constructed from its config by an unwrapped
 * lookup, which never attaches, tunnels or connects. Each with no credential
 * hashed into it (secret_free_digest.ts), as the lookup serves it. A
 * proxied Postgres connection's from its config ({@link proxiedPostgresDigest}),
 * so no tunnel is opened either.
 */
export function connectionDigestReaders(
   assembled: ReturnType<typeof assembleEnvironmentConnections>,
   environmentPath: string,
): DigestConnection[] {
   let unwrapped: MalloyConfig | undefined;
   const constructed = () =>
      (unwrapped ??= unopenedConfig(assembled, environmentPath));
   return [...assembled.metadata.values()].flatMap((m) => {
      const name = m.apiConnection.name;
      if (!name) return [];
      const fingerprint = m.apiConnection.fingerprint;
      if (fingerprint) {
         return [
            {
               name,
               family: FINGERPRINT_FAMILY,
               digest: async () => fingerprint,
            },
         ];
      }
      // The driver its config builds, which its digest names first: two
      // drivers' digests never collide.
      const family = String(
         (assembled.pojo.connections[name] as { is?: unknown } | undefined)
            ?.is ?? "unknown",
      );
      if (unreadableSecretField(m.apiConnection) !== undefined) {
         // A BigQuery key can name the project its digest hashes: without
         // it the digest is not known, so it counts as unread.
         return [
            {
               name,
               family,
               digest: async () =>
                  refuseUnreadableSecret(name, m.apiConnection) as never,
            },
         ];
      }
      if (buildsWithMalloyDuckDB(assembled.pojo.connections[name])) {
         // DuckLake, Azure-attached, plain and MotherDuck: the class it is
         // served through, constructed with its open skipped, so no file is
         // locked and MotherDuck is never logged in to.
         return [
            {
               name,
               family,
               digest: async () =>
                  duckDBDigestUnopened(
                     m,
                     assembled.pojo.connections[name] as CoreConnectionEntry,
                  ),
            },
         ];
      }
      if (m.proxy) {
         return [
            {
               name,
               family,
               digest: async () => proxiedPostgresDigest(m),
            },
         ];
      }
      return [
         {
            name,
            family,
            digest: async () => {
               const connection = await constructUnopened(
                  assembled,
                  constructed,
                  name,
                  m,
               );
               try {
                  return (
                     secretFreeDigest(connection) ??
                     (await connection.getDigest())
                  );
               } finally {
                  await connection.close().catch(() => undefined);
               }
            },
         },
      ];
   });
}
