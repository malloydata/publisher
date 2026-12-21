// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { refuseBuiltinEnvironment } from "../service/logs/builtin_environment";
import {
   lazyCounter,
   lazyHistogram,
   REQUEST_DURATION_BUCKETS_MS,
} from "../telemetry";
import {
   Connection,
   getDialect,
   RunSQLOptions,
   TableSourceDef,
} from "@malloydata/malloy";
import { PersistSQLResults } from "@malloydata/malloy/connection";
import { components } from "../api";
import {
   getMaxQueryRows,
   getMaxResponseBytes,
   getQueryTimeoutMs,
} from "../config";
import {
   BadRequestError,
   ExtractDescribeOriginRefusedError,
   ConnectionError,
   ConnectionNotFoundError,
   databaseAccessFailure,
   sessionBrokerRefusal,
   snowflakeObjectMissing,
   type SnowflakeHome,
   statementRejection,
   StorageAccessDeniedError,
   storageAccessFailure,
   InvalidArgumentError,
   isRaisedRefusal,
   PackageNotFoundError,
   PayloadTooLargeError,
   QueryCancelledError,
   QueryTimeoutError,
   TableNotFoundError,
   UnconfiguredConnectionError,
} from "../errors";
import { errorCodeOf } from "../error_code";
import { bigIntReplacer } from "../service/query/json_utils";
import { recordQueryCapExceeded } from "../service/query/query_cap_metrics";
import { logger } from "../logger";
import { assertBodyNamesPath, assertSafePackageName } from "../path_safety";
import { redactLocation, redactSecrets } from "../redaction";
import {
   isDatabaseStatementTimeout,
   runWithQueryTimeout,
} from "../service/query/query_timeout";
import { raceStatementAbort } from "../service/connections/statement_cancel";
import {
   type AccessIdentity,
   withAccessRecord,
} from "../service/governance/access_record";
import { testConnectionConfig } from "../service/connections/connection";
import {
   connectionDialectOf,
   registeredConnectionType,
} from "../service/connections/types";
import {
   toPublicConnection,
   toPublicConnections,
} from "../service/connections/connection_public_view";
import {
   PACKAGE_SANDBOX_CONNECTION,
   validateConnectionSqlFields,
   validateDuckdbApiSurface,
   validateReservedAttachNames,
} from "../service/connections/connection_config";
import { managedReadSchemas } from "../service/connections/connection_type";
import {
   managedCatalogMessage,
   managedCatalogRefusal,
   managedTablePathRefusal,
   withoutCatalogSuggestions,
} from "../service/connections/managed_catalog_scope";
import { assertSingleSelect } from "../service/duckdb/single_select";
import {
   assertNotDeclaredTarget,
   MANAGED_DIALECT,
   routeExtractTargets,
   withoutDeclaredTargets,
} from "../service/extracts/extract_route_policy";
import {
   describeExtractColumns,
   type ExtractDescription,
} from "../service/extracts/describe_extract";
import { extractDescribeRequestOf } from "../service/extracts/describe_request";
import {
   duckdbOriginRefusal,
   relayedForProxy,
   shapesReadBy,
} from "../service/extracts/proxy_route";
import {
   meterStatement,
   responseBytes,
   usageCatalog,
   type PendingStatementUsage,
} from "../service/connections/statement_usage";
import { ConnectionService } from "../usecases/connections";
import {
   type ColumnCollations,
   driverStatements,
   wrappedRows,
   readColumnCollations,
   readTableStats,
   statsCountRows,
} from "../service/materialization";
import type { ForwardedCollations } from "../service/connections/types/types";
import { duckdbTablePathLiteral, TablePath } from "../service/core/quoting";
import {
   columnsOfSchema,
   forwardedTableCollations,
   forwardedTableStats,
   forwardsTableReads,
   getSchemasForConnection,
   listTablesForSchema,
   validateAzureUrl,
} from "../service/connections/db_utils";
import {
   mergeQueryMetadata,
   mintCorrelationId,
   parseQueryClass,
   parseSuppliedQueryMetadata,
   queryMetadataViolations,
   type QueryClass,
   type QueryMetadata,
} from "../service/connections/query_metadata";
import type { Environment } from "../service/environment/environment";
import type { QuerySlotHandle } from "../service/query/query_concurrency";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import {
   isStreamingConnection,
   streamSqlWithBudget,
   UnreadableRowError,
} from "./stream_helpers";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../service/core/identity";
import { withPackageSandboxUse } from "../service/duckdb/package_sandbox_use";
import { columnNamed } from "../service/materialization/domain/column_diff";

type ApiConnection = components["schemas"]["Connection"];
type ApiConnectionStatus = components["schemas"]["ConnectionStatus"];
type ApiSqlSource = components["schemas"]["SqlSource"];
type ApiTable = components["schemas"]["Table"];
type ApiColumn = components["schemas"]["Column"];
type ApiQueryData = components["schemas"]["QueryData"];
type ApiTemporaryTable = components["schemas"]["TemporaryTable"];
type ApiSchema = components["schemas"]["Schema"];
type ApiTableStats = components["schemas"]["TableStats"];

function validateAzureAttachedDatabases(connectionConfig: ApiConnection): void {
   if (connectionConfig.type !== "duckdb") return;
   const attachedDbs =
      connectionConfig.duckdbConnection?.attachedDatabases || [];
   for (const db of attachedDbs) {
      if (db.type !== "azure" || !db.azureConnection) continue;
      const { authType, sasUrl, fileUrl } = db.azureConnection;
      if (authType === "sas_token" && sasUrl) {
         validateAzureUrl(sasUrl, `"${db.name}" sasUrl`);
      } else if (authType === "service_principal" && fileUrl) {
         validateAzureUrl(fileUrl, `"${db.name}" fileUrl`);
      }
   }
}

function validateAdminAuthoredConnection(
   connectionName: string,
   connectionConfig: ApiConnection,
): void {
   if (connectionName === "duckdb" || connectionConfig.name === "duckdb") {
      throw new BadRequestError(
         "Connection name 'duckdb' is reserved for per-package sandboxes. Choose a different name for environment-level DuckDB connections (e.g. 'shared_duckdb').",
      );
   }

   try {
      validateDuckdbApiSurface(connectionConfig);
      // The path's name is the one stored (a create refuses a body naming
      // another, and an update stores under the path's), so it is the one
      // checked: a body may omit its own.
      validateReservedAttachNames({
         ...connectionConfig,
         name: connectionName,
      });
   } catch (error) {
      throw new BadRequestError((error as Error).message);
   }

   // The connection's author is right here, so tell them: a property the
   // contract rejects (e.g. a hyphen in `cost-centre`) would otherwise be
   // dropped at dispatch and surface only as a metric. Config LOAD warns
   // instead (see assembleEnvironmentConnections): a tag must never fail an
   // environment.
   for (const field of ["queryMetadata", "queryMetadataEnforced"] as const) {
      const violations = queryMetadataViolations(connectionConfig[field]);
      if (violations.length > 0) {
         throw new BadRequestError(
            `Connection "${connectionName}" ${field} is invalid: ${violations.join("; ")}`,
         );
      }
   }
}

/**
 * BigQuery's driver signals failure by RETURNING `error.message` instead of
 * throwing, discarding the structured `code: 404` the Google client gave it
 * (`@malloydata/db-bigquery` fetchTableSchema). That text is the only surviving
 * signal, so a missing table is told apart from a broken connection by matching
 * BigQuery's own API wording.
 *
 * Deliberately not generalized. Postgres reports a missing table as the generic
 * "Unable to read schema.", and guessing would be worse than leaving it 502.
 * (On the sqlSource, sqlQuery and sqlTemporaryTable paths a Postgres rejection
 * carries a SQLSTATE, which statementRejection reads; getTable's Postgres
 * driver returns text and drops the code.) Snowflake throws its error with the
 * code intact, so snowflakeObjectMissing reads that instead of any text.
 */
const BIGQUERY_NOT_FOUND = /^Not found: (Table|Dataset)\b/;

/**
 * A path that cannot name a table in this dialect at all -- BigQuery needs
 * `dataset.table`, so a bare `sales` is rejected before any lookup happens. The
 * caller's argument is malformed, which is a 400, not a 404. Reached constantly
 * while a path is being typed.
 */
const BIGQUERY_IMPROPER_PATH = /^Improper table path\b/;

/**
 * DuckDB -- the sandbox, and the Azure and DuckLake connections built on it --
 * rejects rather than resolving empty, so a missing table arrives as a thrown
 * catalog error. DuckDB 2.0 words all three shapes of an absent object as
 * `Catalog Error: Table with name … does not exist`: a missing table, a
 * missing schema behind a table lookup (`… because schema "s" does not
 * exist`), and a missing catalog on a three-part path (`… because schema
 * "c.s" does not exist`; 1.x said `Binder Error: Catalog "c" does not exist`).
 *
 * Deliberately not `Catalog Error: .* does not exist`: DuckDB words a missing
 * EXTENSION the same way ("Table Function with name read_csv does not exist!"),
 * which is a misconfigured deployment. A 404 would hide a broken Azure or
 * DuckLake connection behind the one status nobody investigates.
 *
 * Likewise no pattern for `IO Error: No files found that match the pattern`:
 * for DuckLake or an Azure blob an absent file means corruption or a
 * misconfigured mount, not a mistyped name.
 */
const DUCKDB_TABLE_NOT_FOUND =
   /^Catalog Error: Table with name .+ does not exist/;

function driverErrorToPublisherError(message: string): Error {
   if (
      BIGQUERY_NOT_FOUND.test(message) ||
      DUCKDB_TABLE_NOT_FOUND.test(message)
   ) {
      return new TableNotFoundError(message);
   }
   if (BIGQUERY_IMPROPER_PATH.test(message)) {
      return new InvalidArgumentError(message);
   }
   return new ConnectionError(message);
}

/**
 * The database and schema a Snowflake connection's config names, so a
 * failure on them stays a 502 ({@link snowflakeObjectMissing}). Undefined for
 * a connection with no Snowflake config, or one that cannot be found.
 *
 * Read without testing the connection's type: the home is consulted only for
 * an error carrying Snowflake's own code, and can only keep it a 502.
 *
 * Read it once the connection that will run is resolved, before awaiting the
 * work: an update replaces the config at once, while the connection it
 * retires runs on for a while. Read in a catch, it would judge a failure on
 * the old database by the new config.
 */
function snowflakeHome(
   environment: Pick<Environment, "getApiConnection">,
   connectionName: string,
): SnowflakeHome | undefined {
   try {
      const config =
         environment.getApiConnection(connectionName).snowflakeConnection;
      return config
         ? { database: config.database, schema: config.schema }
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * Shared by the two schema-introspection catches. Both take a driver failure
 * that may be a thrown Error, a thrown string, or an already-classified error,
 * and answer with the narrowest error the message supports.
 */
function classifyDriverFailure(
   error: unknown,
   home: SnowflakeHome | undefined,
): Error {
   if (
      error instanceof TableNotFoundError ||
      error instanceof InvalidArgumentError ||
      isRaisedRefusal(error)
   ) {
      return error;
   }
   const message =
      error instanceof Error
         ? error.message
         : typeof error === "string"
           ? error
           : JSON.stringify(error);
   return (
      databaseAccessFailure(error) ??
      snowflakeObjectMissing(error, home) ??
      statementRejection(error) ??
      driverErrorToPublisherError(message)
   );
}

/**
 * A failure running SQL the caller sent: a 502 with the driver's text logged
 * and generalized, unless the database was unreachable (502 with
 * `reason: CONNECTION_FAILED`), rejected the credentials (424 with
 * `reason: CONNECTION_AUTH_FAILED`), answered that an object the statement
 * names does not exist (404: a Postgres table, or a Snowflake object other
 * than the connection's own database or schema, which Snowflake also answers
 * for one the role cannot see), or -- Postgres and BigQuery, and Snowflake
 * for the rows a statement read -- rejected the statement itself (400 with
 * the driver's message).
 *
 * `home` is read when the connection that ran the statement was resolved,
 * not here: an update can replace the config while the old connection still
 * runs.
 */
function sqlRunFailure(
   error: unknown,
   subject: string,
   environment: Pick<Environment, "isConfiguredStorageUrl">,
   home: SnowflakeHome | undefined,
): Error {
   if (isRaisedRefusal(error)) return error;
   // Postgres's own statement timeout, as it is, so runWithQueryTimeout
   // answers it as a timeout (504) rather than a connection error.
   if (isDatabaseStatementTimeout(error)) return error as Error;
   return (
      databaseAccessFailure(error) ??
      // The storage behind a table refused the read: 403, as on the query
      // route, rather than an outage's 502. Only this case changes; every
      // other warehouse rejection keeps its status.
      judgedStorageRefusal(
         storageAccessFailure(error, subject, "connection"),
         environment,
      ) ??
      snowflakeObjectMissing(error, home) ??
      statementRejection(error) ??
      new ConnectionError((error as Error).message)
   );
}

/**
 * Runs the first of `statements` ({@link driverStatements}) that Postgres
 * accepts. It moves to the next only when Postgres rejects the text it was
 * given: a syntax error (SQLSTATE 42601), or a feature it does not support
 * there (0A000). That is how a statement reaches a wrapper that can hold it,
 * or runs as sent: a WITH whose main statement writes fails the subquery
 * wrapper (42601), a WITH whose CTE writes fails both wrappers (0A000, "must
 * be at the top level"), and a write without RETURNING fails the CTE wrapper
 * (0A000). The last statement, the caller's as sent, is run with no fallback,
 * so a caller's own syntax error is answered with the error about their text.
 *
 * The statement still runs once: only a rejection of the text itself falls
 * back, and Postgres raises that before anything runs. Such an error either
 * carries `position`, its offset in the text (the parser and the analyzer), or
 * comes from the rewriter (`file` is `rewriteHandler.c`), which runs after
 * those and before planning. The rewriter is how a table's rule refuses the
 * CTE wrapper: a DO ALSO rule fails `INSERT ... RETURNING` under WITH (0A000,
 * no `position`), where the statement as sent is valid. A syntax error that
 * dynamic SQL (a function's EXECUTE) raises while the statement runs has no
 * `position`, only `internalPosition`, and by then the statement has run, so
 * it is thrown.
 *
 * A wrapper's rows go through {@link wrappedRows}; the statement as sent
 * answers with the driver's rows.
 */
async function runFirstAccepted<T extends { rows: unknown[] }>(
   statements: string[],
   run: (sql: string) => Promise<T>,
): Promise<T> {
   const last = statements.length - 1;
   for (let i = 0; i < last; i++) {
      try {
         return wrappedRows(await run(statements[i]));
      } catch (error) {
         const rejected = error as {
            code?: unknown;
            position?: unknown;
            file?: unknown;
         } | null;
         const beforeRunning =
            rejected?.position !== undefined ||
            rejected?.file === "rewriteHandler.c";
         if (
            (rejected?.code !== "42601" && rejected?.code !== "0A000") ||
            !beforeRunning
         )
            throw error;
      }
   }
   return run(statements[last]);
}

/**
 * Refuse raw SQL on a managed connection that names anything outside the
 * schemas it may read (managed_catalog_scope.ts), before it runs.
 */
async function assertManagedCatalogScope(
   connectionName: string,
   sqlStatement: string,
   schemas: ReadonlySet<string>,
): Promise<void> {
   const refused = await managedCatalogRefusal(
      sqlStatement,
      connectionName,
      schemas,
   );
   if (refused) {
      throw new BadRequestError(
         managedCatalogMessage("Raw SQL", connectionName, refused),
      );
   }
}

/**
 * Refuse a metadata read on a managed connection of a table outside the
 * schemas it may read, as its `.table()` read is refused
 * (managed_catalog_scope.ts): the path checked is the one read, its parts
 * folded and re-quoted as the read re-quotes them.
 */
async function assertManagedTableScope(
   connectionName: string,
   tablePath: string,
   dialect: string,
   schemas: ReadonlySet<string>,
): Promise<void> {
   const parts = TablePath.foldedParts(tablePath, dialect);
   const refused = parts
      ? await managedTablePathRefusal(
           TablePath.render(parts, dialect),
           connectionName,
           schemas,
        )
      : "a table path it cannot read";
   if (refused) {
      throw new BadRequestError(
         managedCatalogMessage("A table read", connectionName, refused),
      );
   }
}

/**
 * `tablePath` as the SQL a table read runs: each part quoted for `dialect`,
 * an unquoted part folded as the dialect folds it, so it names the table it
 * names unquoted and nothing else. A path that does not parse is refused.
 */
function quotedTablePath(tablePath: string, dialect: string): string {
   const parts = TablePath.foldedParts(tablePath, dialect);
   if (!parts) {
      throw new BadRequestError(
         `${JSON.stringify(tablePath)} is not a table path: each part is a name or a quoted name, separated by dots`,
      );
   }
   return TablePath.render(parts, dialect);
}

/**
 * `refusal` marked managed when its URL lies under a data path `environment`
 * configures (StorageAccessDeniedError.managed).
 */
function judgedStorageRefusal(
   refusal: StorageAccessDeniedError | undefined,
   environment: Pick<Environment, "isConfiguredStorageUrl"> | undefined,
): StorageAccessDeniedError | undefined {
   if (refusal?.url !== undefined && environment) {
      refusal.managed = environment.isConfiguredStorageUrl(refusal.url);
   }
   return refusal;
}

/**
 * Schema listing lets most driver failures through as they are (a 500), but
 * an unreachable database or rejected credentials answer the same as on every
 * other route that reaches the database.
 */
async function withDatabaseAccessClassified<T>(
   list: () => Promise<T>,
): Promise<T> {
   try {
      return await list();
   } catch (error) {
      throw databaseAccessFailure(error) ?? error;
   }
}

const connectionOperations = lazyCounter(
   "publisher_connection_operations_total",
   "Connection create/update/delete/test requests. Labels: operation ('create'|'update'|'delete'|'test'), type (the connection type, 'unknown' when absent or unrecognised), outcome ('success'|'failed'|'refused'). 'failed' is a test that ran and could not connect; 'refused' threw (a 4xx or 5xx).",
);

const connectionOperationDuration = lazyHistogram(
   "publisher_connection_operation_duration_ms",
   "Wall-clock duration of a connection create/update/delete/test request. Labels as publisher_connection_operations_total.",
   { buckets: REQUEST_DURATION_BUCKETS_MS },
);

/** Run a connection operation and count and time it once, however it ends. */
async function metered<T>(
   operation: "create" | "update" | "delete" | "test",
   type: unknown,
   run: () => Promise<T>,
   outcomeOf: (result: T) => string = () => "success",
): Promise<T> {
   const label = {
      operation,
      type: registeredConnectionType(type) ?? "unknown",
   };
   const startedAt = performance.now();
   const record = (outcome: string) => {
      const labels = { ...label, outcome };
      connectionOperations().add(1, labels);
      connectionOperationDuration().record(
         performance.now() - startedAt,
         labels,
      );
   };
   try {
      const result = await run();
      record(outcomeOf(result));
      return result;
   } catch (error) {
      record("refused");
      throw error;
   }
}

/**
 * A table path on a DuckLake connection under its catalog (the connection's
 * name), as `getTable` and the metadata operations read it; any other
 * connection's path as it is. db-publisher sends `tablePath.split('.')[0]`
 * as the schema, so `table('t')` arrives as schema `t`, which reads the
 * catalog's default schema; a `schema.table` path gains the catalog; a path
 * of three or more parts, or one already under the catalog, is kept. Parts
 * are counted as `dialect` parses them, so a quoted part holding a dot is
 * one part.
 */
function catalogTablePath(
   connection: ApiConnection,
   connectionName: string,
   schemaName: string,
   tablePath: string,
   dialect: string,
): string {
   if (connection.type !== "ducklake") return tablePath;
   const parsed = TablePath.parts(tablePath, dialect);
   const parts = parsed?.length ?? tablePath.split(".").length;
   if (parts === 1) {
      return schemaName === tablePath
         ? `${connectionName}.${tablePath}`
         : `${connectionName}.${schemaName}.${tablePath}`;
   }
   const underCatalog =
      (parsed?.[0] ?? tablePath.split(".")[0]) === connectionName;
   return parts === 2 && !underCatalog
      ? `${connectionName}.${tablePath}`
      : tablePath;
}

/**
 * The path a metadata operation reads: a DuckLake table under its catalog
 * ({@link catalogTablePath}); elsewhere a bare name qualified by
 * `schemaName`, as the listing qualifies it, and any other path as it is.
 */
function metadataTablePath(
   connection: ApiConnection,
   connectionName: string,
   schemaName: string,
   tablePath: string,
   dialect: string,
): string {
   const catalogued = catalogTablePath(
      connection,
      connectionName,
      schemaName,
      tablePath,
      dialect,
   );
   if (catalogued !== tablePath) return catalogued;
   const parts = TablePath.parts(tablePath, dialect) ?? [tablePath];
   return parts.length === 1 ? `${schemaName}.${tablePath}` : tablePath;
}

/** The extra parts a table read may include (its `include` query parameter). */
export const TABLE_INCLUDES = ["collations"] as const;
export type TableInclude = (typeof TABLE_INCLUDES)[number];

/**
 * `table` with a collation read merged in: each column the read names gains
 * its `nativeType` and, where read, `collation` (and `storedAsDouble`); a
 * column the read does not name gains neither. A column the read names that
 * matches no listed column (a BigQuery field the listing left out: a name
 * that is not a plain identifier, or one nested deeper than the listing
 * goes) is added with the `type` Malloy's schema read would give it
 * ({@link listedTypeOf}), so the answer holds every collation the read found
 * and a proxy's simulated build can judge every string field.
 * It goes after its record and that record's members ({@link
 * withUnlistedMember}), so members still follow their record. Matched
 * exactly or case-blind, as {@link columnNamed} matches, so no column is
 * listed twice. The table gains `method`, `asOf`, `relationKind` and
 * `collationRead` where they were read, and `defaultCollation` or
 * `collationUnsupported`.
 */
function mergedCollations(
   table: ApiTable,
   read: ColumnCollations | ForwardedCollations,
   dialectName: string,
): ApiTable {
   const readColumns = read.columns ?? [];
   const listed = table.columns ?? [];
   const matched = new Set<(typeof readColumns)[number]>();
   const merged = listed.map((c): ApiColumn => {
      const own = c.name ? columnNamed(readColumns, c.name) : undefined;
      if (!own) return c;
      matched.add(own);
      return {
         ...c,
         nativeType: own.nativeType,
         ...(own.collation !== undefined ? { collation: own.collation } : {}),
         ...(own.storedAsDouble ? { storedAsDouble: true } : {}),
      };
   });
   const unlisted = readColumns.filter(
      (r) => !matched.has(r) && !listed.some((c) => c.name === r.name),
   );
   // A shallower member first, so a deeper one finds its record placed.
   const byDepth = [...unlisted].sort(
      (a, b) => a.name.split(".").length - b.name.split(".").length,
   );
   const columns = byDepth.reduce<ApiColumn[]>(
      (out, r) =>
         withUnlistedMember(out, {
            name: r.name,
            type: listedTypeOf(r.nativeType, dialectName),
            nativeType: r.nativeType,
            ...(r.collation !== undefined ? { collation: r.collation } : {}),
            ...(r.storedAsDouble ? { storedAsDouble: true } : {}),
         }),
      merged,
   );
   return {
      ...table,
      columns,
      method: read.method,
      asOf: read.asOf,
      ...(read.relationKind !== undefined
         ? { relationKind: read.relationKind }
         : {}),
      ...(read.collationRead !== undefined
         ? { collationRead: read.collationRead }
         : {}),
      ...(read.collationUnsupported !== undefined
         ? { collationUnsupported: read.collationUnsupported }
         : { defaultCollation: read.defaultCollation ?? null }),
   };
}

/**
 * A column's `type` from its native type, by the rules Malloy's schema read
 * types a listed column with: `record` for a struct, `array` for an array
 * (of records or of values), the dialect's type for a scalar, and
 * `sql native` for a type the dialect does not know. Never `string` for an
 * unknown type: that would let a query treat a GEOGRAPHY or BYTES value as
 * text.
 */
function listedTypeOf(nativeType: string, dialectName: string): string {
   if (/^\s*STRUCT\b/i.test(nativeType)) return "record";
   if (/^\s*ARRAY\b/i.test(nativeType) || /\[\]\s*$/.test(nativeType)) {
      return "array";
   }
   try {
      return getDialect(dialectName).sqlTypeToMalloyType(nativeType).type;
   } catch {
      return "sql native";
   }
}

/**
 * `columns` with `member` added after its record: the column whose name is
 * the longest that `member`'s name extends by a dot, and every column
 * listed after it under that name. A member whose record is not listed goes
 * at the end.
 */
function withUnlistedMember<C extends { name?: string }>(
   columns: readonly C[],
   member: C,
): C[] {
   const name = member.name ?? "";
   let record = -1;
   columns.forEach((c, i) => {
      const own = c.name ?? "";
      if (
         own !== "" &&
         name.startsWith(`${own}.`) &&
         (record < 0 || own.length > (columns[record].name ?? "").length)
      ) {
         record = i;
      }
   });
   if (record < 0) return [...columns, member];
   const prefix = `${columns[record].name}.`;
   let at = record + 1;
   while (at < columns.length && (columns[at].name ?? "").startsWith(prefix)) {
      at++;
   }
   return [...columns.slice(0, at), member, ...columns.slice(at)];
}

/** How a caller asks for a metadata operation, beyond the table it names. */
export interface TableMetadataOptions {
   /**
    * False: a connection whose stats are counted (DuckDB) answers DuckDB's
    * row-group estimate, banded, rather than count, or `unsupported` for a
    * table DuckDB does not store itself. The REST route counts; the MCP table
    * tier does not.
    */
   countRows?: boolean;
   /** Who asked, for the access record a counted stats answer writes. */
   identity?: AccessIdentity;
   /** Aborted when the caller goes away. */
   signal?: AbortSignal;
   /**
    * Takes the query slot a stats read holds while it runs (the REST route's
    * pool), throwing at the cap.
    */
   admit?: () => QuerySlotHandle;
}

export class ConnectionController {
   private environmentStore: ConnectionAdmin;
   private connectionService: ConnectionService;
   constructor(environmentStore: ConnectionAdmin) {
      this.environmentStore = environmentStore;
      this.connectionService = new ConnectionService(environmentStore);
   }

   /**
    * Gets the appropriate Malloy connection for a given connection name.
    * For DuckDB connections, retrieves from package level; for others, from environment level.
    */
   private getApiConnectionForLookup(
      environment: Environment,
      connectionName: string,
   ): ApiConnection {
      if (connectionName === "duckdb") {
         return {
            name: "duckdb",
            type: "duckdb",
            duckdbConnection: { attachedDatabases: [] },
         };
      }
      return environment.getApiConnection(connectionName);
   }

   /** A managed connection's DuckLake catalog, for its usage records. */
   private managedCatalog(
      environment: Environment,
      connectionName: string,
   ): string | undefined {
      try {
         return usageCatalog(
            this.getApiConnectionForLookup(environment, connectionName),
         );
      } catch {
         return undefined;
      }
   }

   /**
    * Whether caller SQL on this connection runs only as a single SELECT, and
    * why: a managed DuckLake connection, or a locked-down DuckDB connection
    * (the package sandbox, an environment `duckdb`, `ducklake` or
    * `motherduck` connection; duckdb_lockdown.ts), whose confinement is
    * read-only for raw SQL. Undefined for any other connection.
    */
   private singleSelectKind(
      environment: Environment,
      connectionName: string,
   ): "managed database" | "locked-down DuckDB connection" | undefined {
      if (this.isManagedConnection(environment, connectionName)) {
         return "managed database";
      }
      let type: string | undefined;
      try {
         type = this.getApiConnectionForLookup(
            environment,
            connectionName,
         ).type;
      } catch (error) {
         if (error instanceof ConnectionNotFoundError) return undefined;
         throw error;
      }
      return connectionDialectOf(type)?.lockedDown === true
         ? "locked-down DuckDB connection"
         : undefined;
   }

   /**
    * A managed DuckLake connection (a platform database's connection view). A
    * name the environment does not configure is not one; the lookup that
    * follows answers it.
    */
   /**
    * The extract targets package `packageName` declares into managed
    * connection `connectionName`, for a package-scoped route
    * (extracts/extract_route_policy.ts); empty at environment scope, for the
    * package's sandbox and for any connection that is not a managed
    * database, which no extract is built into. Reading them resolves the
    * package, so a route on a package that does not load fails with its load
    * error rather than answering in its name.
    */
   private async packageExtractTargets(
      environment: Environment,
      connectionName: string,
      packageName: string | undefined,
      versionId: VersionRef,
   ): Promise<ReadonlySet<string>> {
      if (
         !packageName ||
         connectionName === PACKAGE_SANDBOX_CONNECTION ||
         !this.isManagedConnection(environment, connectionName)
      ) {
         return new Set();
      }
      const pkg = await environment.getPackage(
         parsePackageName(packageName),
         false,
         { versionId },
      );
      return routeExtractTargets(pkg.getMalloyConfig(), connectionName);
   }

   /** Refuse a package-scoped read of a declared extract target's table, before anything is read. */
   private async assertNoPackageExtractTarget(
      environment: Environment,
      connection: ApiConnection,
      connectionName: string,
      schemaName: string,
      tablePath: string,
      packageName: string | undefined,
      versionId: VersionRef,
   ): Promise<void> {
      if (!packageName) return;
      const targets = await this.packageExtractTargets(
         environment,
         connectionName,
         packageName,
         versionId,
      );
      if (targets.size === 0) return;
      // Read with the managed connection's own quoting, as the binder reads a `.table()` path.
      assertNotDeclaredTarget(
         metadataTablePath(
            connection,
            connectionName,
            schemaName,
            tablePath,
            MANAGED_DIALECT,
         ),
         connectionName,
         targets,
         packageName,
      );
   }

   private isManagedConnection(
      environment: Environment,
      connectionName: string,
   ): boolean {
      try {
         return (
            this.getApiConnectionForLookup(environment, connectionName)
               .managed === true
         );
      } catch (error) {
         if (error instanceof ConnectionNotFoundError) return false;
         throw error;
      }
   }

   /** The schemas raw SQL on a managed connection may name (managed_catalog_scope.ts). */
   private configuredManagedSchemas(
      environment: Environment,
      connectionName: string,
   ): ReadonlySet<string> {
      return managedReadSchemas(
         this.getApiConnectionForLookup(environment, connectionName),
      );
   }

   /**
    * A connection's default per-query metadata, or null when it declares none.
    * Fails open: metadata is observability, so a connection whose config can't be
    * read contributes no default rather than failing the query the caller asked
    * for.
    */
   private async connectionQueryMetadata(
      environmentName: string,
      connectionName: string,
   ): Promise<{
      default: QueryMetadata | null;
      enforced: QueryMetadata | null;
   }> {
      try {
         const environment = await this.environmentStore.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         const connection = this.getApiConnectionForLookup(
            environment,
            connectionName,
         );
         return {
            default: connection.queryMetadata ?? null,
            enforced: connection.queryMetadataEnforced ?? null,
         };
      } catch (error) {
         // Fails open, but logged: the enforced layer is lost here and no
         // metric covers it.
         logger.debug("No query-metadata layers for connection", {
            connectionName,
            error,
         });
         return { default: null, enforced: null };
      }
   }

   /**
    * How {@link listTables} writes a table's `resource` for `schemaName`: the
    * connection's Malloy dialect, and how many identifiers the path holds
    * (the schema's, the table, and a catalog the listing puts in front).
    * `depth` is undefined where the listing is not this server's (a proxied
    * connection relays its remote's).
    */
   public async listedTablePathShape(
      environmentName: string,
      connectionName: string,
      schemaName: string,
      packageName?: string,
   ): Promise<{ dialectName: string; depth: number | undefined }> {
      const { dialectName } = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
      );
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      return { dialectName, depth: listedPathDepth(connection, schemaName) };
   }

   /**
    * The Malloy connection a route runs against. Failures are classified here,
    * before any route's own catch, because resolving a connection can already
    * reach the database (a Postgres SSH tunnel opens on first lookup).
    *
    * A name the environment does not configure is a 404, as on the listing
    * routes: the caller typed it. The 424 `CONNECTION_NOT_FOUND` is for a
    * model naming a deleted connection, which the caller did not choose.
    */
   private async getMalloyConnection(
      environmentName: string,
      connectionName: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<Connection> {
      try {
         // A package sandbox this lookup opens is counted as the route's (package_sandbox_use.ts).
         return await withPackageSandboxUse(
            { trigger: "connection_route" },
            () =>
               this.lookupMalloyConnection(
                  environmentName,
                  connectionName,
                  packageName,
                  versionId,
               ),
         );
      } catch (error) {
         if (error instanceof UnconfiguredConnectionError) {
            throw new ConnectionNotFoundError(
               `Connection ${connectionName} not found`,
            );
         }
         throw databaseAccessFailure(error) ?? error;
      }
   }

   private async lookupMalloyConnection(
      environmentName: string,
      connectionName: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<Connection> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );

      // "duckdb" is the per-package sandbox (the name is reserved at the
      // environment level), so the caller must say which package to use.
      if (connectionName === "duckdb") {
         const packages = await environment.listPackages();
         if (packageName) {
            // A package this server does not hold is a missing resource, so
            // 404 -- including when it holds no packages at all. Routers treat
            // a 404 as "this worker no longer serves that package" and
            // re-resolve; a 400 leaves them routing to the same stale worker.
            const known = packages.some((p) => p.name === packageName);
            if (!known) {
               throw new PackageNotFoundError(
                  `Package "${packageName}" not found in environment "${environmentName}"`,
               );
            }
            const pkg = await environment.getPackage(
               parsePackageName(packageName),
               false,
               {
                  versionId,
               },
            );
            return await pkg.getMalloyConnection(connectionName);
         }
         if (packages.length === 0) {
            // Surfaces the standard "connection not found".
            return await environment.getMalloyConnection(connectionName);
         }
         if (packages.length === 1) {
            const onlyPackage = packages[0].name;
            if (!onlyPackage) {
               throw new ConnectionError("Package name is undefined", {
                  callerSafe: true,
               });
            }
            const pkg = await environment.getPackage(
               parsePackageName(onlyPackage),
            );
            return await pkg.getMalloyConnection(connectionName);
         }
         throw new BadRequestError(
            `Ambiguous "duckdb" connection lookup: environment "${environmentName}" has multiple packages, ` +
               `and the "duckdb" sandbox exists once per package. Name one of: ${packages
                  .map((p) => p.name)
                  .filter(Boolean)
                  .join(", ")}. ` +
               `Over MCP pass it as the packageName argument; over REST use ` +
               `/environments/${environmentName}/packages/{packageName}/connections/duckdb/...`,
         );
      } else {
         // A package route that names a version is answered for that version even though the connection is the environment's: an
         // unknown version is 404 and an archived one 410, as on every other
         // package route.
         if (packageName) {
            await environment
               .getVersionService()
               ?.resolve(packageName, versionId.requested());
         }
         return await environment.getMalloyConnection(connectionName);
      }
   }

   /**
    * Fetches a table's schema via the Malloy connection's fetchTableSchema,
    * returning an ApiTable with columns and the raw source JSON. The driver
    * reads `tablePath`; the answer names the table `resource`, in `source`
    * too.
    */
   private async fetchTable(
      malloyConnection: Connection,
      home: SnowflakeHome | undefined,
      tableKey: string,
      tablePath: string,
      resource: string = tablePath,
   ): Promise<ApiTable> {
      try {
         const source = await (
            malloyConnection as Connection & {
               fetchTableSchema: (
                  tableKey: string,
                  tablePath: string,
               ) => Promise<TableSourceDef | string | undefined>;
            }
         ).fetchTableSchema(tableKey, tablePath);
         if (!source) {
            throw new TableNotFoundError(`Table ${tablePath} not found`);
         }
         // BigQueryConnection returns `error.message` as a string on failure instead of throwing.
         if (typeof source === "string") {
            // The SQL Server connector answers an object the server reports
            // missing (its error 208) with this exact text.
            if (source === `Table ${tablePath} not found`) {
               throw new TableNotFoundError(source);
            }
            // Malloy's Postgres and Databricks drivers return a failed lookup
            // as `Error fetching schema for <path>: <driver message>`, and the
            // SQL Server connector as `Error fetching schema for table <path>:
            // <number>: <driver message>`, the number being SQL Server's (0
            // for a failure before the server answered). Both drop the error's
            // code. The driver message is still matched like any other
            // code-less one, so a dead database answers 502 CONNECTION_FAILED
            // here as on every other route.
            const driverMessage = lookupFailureDriverMessage(source, tablePath);
            const accessFailure =
               driverMessage === undefined
                  ? undefined
                  : databaseAccessFailure(new Error(driverMessage));
            throw accessFailure ?? driverErrorToPublisherError(source);
         }

         return {
            source: JSON.stringify(
               resource === tablePath
                  ? source
                  : { ...source, tablePath: resource },
            ),
            resource,
            // A record column is followed by its members, as in a listing.
            columns: columnsOfSchema(source.fields),
         };
      } catch (error) {
         // Where most not-founds land: every driver but BigQuery rejects
         // rather than returning a message, so the checks above never see them.
         const classified = classifyDriverFailure(error, home);
         if (
            classified instanceof TableNotFoundError ||
            classified instanceof InvalidArgumentError
         ) {
            // A caller's bad reference, not a fault: warn, so a mistyped path
            // cannot fill the error log while it is being typed.
            logger.warn("table not resolvable", {
               tableKey,
               tablePath: resource,
               reason: classified.constructor.name,
            });
            throw classified;
         }
         // A connection problem is logged once, at warn, where it is mapped.
         if (databaseAccessFailure(classified)) throw classified;
         // Its cause chain can hold a DuckDB message, which must not be logged.
         if (isRaisedRefusal(error)) throw classified;
         logger.error("fetchTableSchema error", {
            error,
            tableKey,
            tablePath: resource,
         });
         throw classified;
      }
   }

   public async getConnection(
      environmentName: string,
      connectionName: string,
   ): Promise<ApiConnection> {
      if (!environmentName || !connectionName) {
         throw new BadRequestError("Connection payload is required");
      }
      // The in-memory API connection carries `attributes`; the DB row stores
      // raw config and FK columns, which are not the ApiConnection shape.
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      return toPublicConnection(environment.getApiConnection(connectionName));
   }

   public async listConnections(
      environmentName: string,
   ): Promise<ApiConnection[]> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      return toPublicConnections(environment.listApiConnections());
   }

   // Lists schemas (namespaces) available in a connection.
   // For "duckdb", the per-package sandbox, packageName disambiguates which
   // package's DuckDB to browse in a multi-package environment.
   public async listSchemas(
      environmentName: string,
      connectionName: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiSchema[]> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );

      return withDatabaseAccessClassified(() =>
         getSchemasForConnection(connection, malloyConnection),
      );
   }

   // Lists tables available in a schema. For postgres the schema is usually "public".
   // packageName disambiguates per-package "duckdb" lookups (see listSchemas).
   public async listTables(
      environmentName: string,
      connectionName: string,
      schemaName: string,
      tableNames?: string[],
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiTable[]> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );

      const home = snowflakeHome(environment, connectionName);
      const targets = await this.packageExtractTargets(
         environment,
         connectionName,
         packageName,
         versionId,
      );
      let tables;
      try {
         tables = await withDatabaseAccessClassified(() =>
            listTablesForSchema(
               connection,
               schemaName,
               malloyConnection,
               tableNames,
            ),
         );
      } catch (error) {
         // The database this path names, which Snowflake answers the same
         // whether it is absent or hidden from the role: a 404, as on
         // getTable, not a 500.
         throw snowflakeObjectMissing(error, home) ?? error;
      }
      // A declared extract target is not one of this package's tables here.
      return withoutDeclaredTargets(
         tables,
         schemaName,
         connectionName,
         targets,
      );
   }

   public async getConnectionSqlSource(
      environmentName: string,
      connectionName: string,
      sqlStatement: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
      /** Aborted when the client goes away: the describe is cancelled where the driver allows. */
      clientSignal?: AbortSignal,
   ): Promise<ApiSqlSource> {
      await refuseBuiltinEnvironment(
         this.environmentStore,
         environmentName,
         "raw SQL on its connection",
      );
      // A managed database runs one SELECT and nothing else (single_select.ts).
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const singleSelect = this.singleSelectKind(environment, connectionName);
      if (singleSelect) {
         await assertSingleSelect(connectionName, sqlStatement, singleSelect);
      }
      if (singleSelect === "managed database") {
         await assertManagedCatalogScope(
            connectionName,
            sqlStatement,
            this.configuredManagedSchemas(environment, connectionName),
         );
      }

      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );
      const home = snowflakeHome(environment, connectionName);
      try {
         // `fetchSelectSchema` takes no signal: the describe runs under it as
         // its statement's, which DuckDB's statement gate interrupts, and is
         // raced against it, so any other driver answers at the deadline or
         // the disconnect while its describe runs on.
         const schema = await runWithQueryTimeout(
            (signal) =>
               raceStatementAbort(
                  signal,
                  () =>
                     (
                        malloyConnection as Connection & {
                           fetchSelectSchema: (params: {
                              connection: string;
                              selectStr: string;
                           }) => Promise<unknown>;
                        }
                     ).fetchSelectSchema({
                        connection: connectionName,
                        selectStr: sqlStatement,
                     }),
                  malloyConnection.dialectName,
               ),
            getQueryTimeoutMs(),
            clientSignal,
            {
               surface: "connection_sql",
               dialect: malloyConnection.dialectName,
               signalReachesDriver: false,
            },
         );

         // BigQueryConnection returns `error.message` as a string on failure instead of throwing.
         if (typeof schema === "string") {
            throw driverErrorToPublisherError(schema);
         }

         return {
            source: JSON.stringify(schema),
         };
      } catch (error) {
         if (
            error instanceof QueryTimeoutError ||
            error instanceof QueryCancelledError
         ) {
            throw error;
         }
         // Same classification as fetchTable, so an absent reference is not a
         // 502 and a thrown string keeps its message.
         throw classifyDriverFailure(error, home);
      }
   }

   /**
    * An extract query's columns described on this server's connection, for
    * a `publisher` proxy whose remote it is (service/extracts/
    * proxy_describe.ts): the connection's own describe, judged under the
    * caller's options. The caller's SQL is held to what `sqlSource` holds
    * it to (one SELECT on a locked or managed connection, in scope), and the
    * query's shape is read only for its table columns, named as tables are.
    */
   public async describeExtract(
      environmentName: string,
      connectionName: string,
      body: unknown,
   ): Promise<ExtractDescription> {
      await refuseBuiltinEnvironment(
         this.environmentStore,
         environmentName,
         "raw SQL on its connection",
      );
      let request;
      try {
         request = extractDescribeRequestOf(body);
      } catch (error) {
         throw new BadRequestError((error as Error).message);
      }
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const singleSelect = this.singleSelectKind(environment, connectionName);
      if (singleSelect) {
         await assertSingleSelect(connectionName, request.sql, singleSelect);
      }
      if (singleSelect === "managed database") {
         await assertManagedCatalogScope(
            connectionName,
            request.sql,
            this.configuredManagedSchemas(environment, connectionName),
         );
      }
      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
      );
      // A DuckDB-family origin is refused before anything binds: DuckDB
      // reads files at bind, and the environment's instance is locked with
      // its setup's paths allowed (service/extracts/proxy_route.ts).
      const refused = await duckdbOriginRefusal(
         malloyConnection,
         connectionName,
         this.getApiConnectionForLookup(environment, connectionName)?.type,
         request.sql,
      );
      if (refused !== undefined) {
         throw new ExtractDescribeOriginRefusedError(refused);
      }
      const described = await describeExtractColumns(
         malloyConnection,
         {
            sql: request.sql,
            columns: await shapesReadBy(
               request.sql,
               malloyConnection.dialectName,
               request.columns,
            ),
         },
         {
            ...(request.target !== undefined ? { target: request.target } : {}),
            ...(request.file !== undefined ? { file: request.file } : {}),
            exactCompare: request.exactCompare ?? [],
            ...(request.timeoutMs !== undefined
               ? { timeoutMs: request.timeoutMs }
               : {}),
         },
      );
      return relayedForProxy(connectionName, described);
   }

   /**
    * A table and its columns. With `include` naming `collations`, each
    * column also carries its native type and collation and the table its
    * default collation ({@link withCollations}); without it, the table
    * exactly as read, with no further catalog read.
    */
   public async getTable(
      environmentName: string,
      connectionName: string,
      schemaName: string,
      tablePath: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
      options: { include?: ReadonlySet<TableInclude> } = {},
   ): Promise<ApiTable> {
      const table = await this.readTable(
         environmentName,
         connectionName,
         schemaName,
         tablePath,
         packageName,
         versionId,
      );
      if (!options.include?.has("collations")) return table;
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );
      return this.withCollations(table, {
         environment,
         connection,
         connectionName,
         schemaName,
         // The path the table was read on.
         tablePath: catalogTablePath(
            connection,
            connectionName,
            schemaName,
            tablePath,
            malloyConnection.dialectName,
         ),
         malloyConnection,
      });
   }

   private async readTable(
      environmentName: string,
      connectionName: string,
      schemaName: string,
      tablePath: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiTable> {
      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      await this.assertNoPackageExtractTarget(
         environment,
         connection,
         connectionName,
         schemaName,
         tablePath,
         packageName,
         versionId,
      );

      tablePath = catalogTablePath(
         connection,
         connectionName,
         schemaName,
         tablePath,
         malloyConnection.dialectName,
      );

      if (connection.type === "duckdb") {
         const attachedDbs =
            connection.duckdbConnection?.attachedDatabases || [];
         const azureDb = attachedDbs.find(
            (db) =>
               db.type === "azure" &&
               db.name === schemaName &&
               db.azureConnection,
         );
         if (azureDb && azureDb.azureConnection) {
            // Reconstruct the full SAS URL for the specific file
            const azureConn = azureDb.azureConnection;
            const baseUrl =
               azureConn.authType === "sas_token"
                  ? azureConn.sasUrl
                  : azureConn.fileUrl;
            if (baseUrl) {
               // Extract the file name from tablePath (e.g., "a.aircraft.parquet" -> "aircraft.parquet")
               const fileName = tablePath.includes(".")
                  ? tablePath.split(".").slice(1).join(".")
                  : tablePath;
               // Replace the file portion in the base URL with the specific file name
               const urlParts = baseUrl.split("?");
               const basePath = urlParts[0];
               const queryString = urlParts[1] ? `?${urlParts[1]}` : "";
               // Replace the last path segment (or glob) with the actual file name
               const dirPath = basePath.substring(
                  0,
                  basePath.lastIndexOf("/") + 1,
               );
               const fullFileUrl = `${dirPath}${fileName}${queryString}`;

               const table = await this.fetchTable(
                  malloyConnection,
                  undefined,
                  fileName,
                  duckdbTablePathLiteral(fullFileUrl),
                  // The answer's source names the file without the attachment's SAS token.
                  redactLocation(fullFileUrl),
               );
               return { ...table, resource: tablePath };
            }
         }
      }

      // BigQuery's driver reads the path through its tables API, not as SQL,
      // and answers it project-qualified; a `publisher` connection forwards
      // it to its remote, which quotes it there.
      const dialect = malloyConnection.dialectName;
      const sqlPath =
         forwardsTableReads(connection) || dialect === "standardsql"
            ? tablePath
            : quotedTablePath(tablePath, dialect);
      const tableKey = tablePath.split(".").pop();
      if (!tableKey) {
         throw new Error(`Invalid tablePath: ${tablePath}`);
      }
      return this.fetchTable(
         malloyConnection,
         snowflakeHome(environment, connectionName),
         tableKey,
         sqlPath,
         tablePath,
      );
   }

   /**
    * A table's row count, bytes and last modification, admitted like a
    * query: forwarded by a `publisher` proxy connection to its remote,
    * answered by any other from Publisher's own catalog reads
    * (materialization/run/table_metadata_read.ts) over the table's path, a
    * bare name qualified by `schemaName` as the listing qualifies it. On a
    * managed connection the path is held to the schemas it may read, as the
    * table's own read is, before anything runs; the read holds a DuckDB path
    * to the locked gate's refusal and to the relations the catalog lists. It
    * runs under the query timeout, holding a query slot (`options.admit`).
    * Never a row; on a connection whose stats count (DuckDB), the count reads
    * the table, so that answer writes an access record, `ungated` as raw
    * SQL's does. A DuckLake connection reads only its catalog's metadata
    * tables, so it writes no access record; it holds a slot like the rest.
    */
   public async getTableStats(
      environmentName: string,
      connectionName: string,
      schemaName: string,
      tablePath: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
      options: TableMetadataOptions = {},
   ): Promise<ApiTableStats> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      environment.assertCanAdmitQuery();
      const connection = this.getApiConnectionForLookup(
         environment,
         connectionName,
      );
      // Before anything is read or forwarded.
      await this.assertNoPackageExtractTarget(
         environment,
         connection,
         connectionName,
         schemaName,
         tablePath,
         packageName,
         versionId,
      );
      // Held from here, once the connection is known, for every connection:
      // a DuckLake catalog read runs no query on the lake, but it loads the
      // metadata database every reader and writer of the lake shares.
      const slot = options.admit?.();
      let home: SnowflakeHome | undefined;
      try {
         const forwarded = await withDatabaseAccessClassified(() =>
            forwardedTableStats(connection, schemaName, tablePath),
         );
         if (forwarded) return forwarded;
         const malloyConnection = await this.getMalloyConnection(
            environmentName,
            connectionName,
            packageName,
            versionId,
         );
         home = snowflakeHome(environment, connectionName);
         const dialect = malloyConnection.dialectName;
         const resolved = metadataTablePath(
            connection,
            connectionName,
            schemaName,
            tablePath,
            dialect,
         );
         await this.assertManagedScopeOf(
            environment,
            connectionName,
            resolved,
            dialect,
         );
         const read = () =>
            runWithQueryTimeout(
               (signal) =>
                  withDatabaseAccessClassified(() =>
                     readTableStats({
                        connection: malloyConnection,
                        connectionType: connection.type,
                        tablePath: resolved,
                        signal,
                        ...(options.countRows === false
                           ? { countRows: false }
                           : {}),
                        ducklakeMetadataSchema:
                           connection.ducklakeConnection?.catalog
                              ?.metadataSchema,
                     }),
                  ),
               getQueryTimeoutMs(),
               options.signal,
            );
         if (
            options.countRows === false ||
            !statsCountRows(dialect, connection.type)
         ) {
            return await read();
         }
         return await withAccessRecord(
            {
               environment: environmentName,
               package: packageName ?? "",
               connection: connectionName,
               adHoc: true,
               decision: "ungated",
               ...options.identity,
            },
            options.signal,
            read,
         );
      } catch (error) {
         // A table in a database the role cannot see: Snowflake answers its
         // information_schema read as it answers an absent one, so a 404, as
         // on getTable, not a 500.
         throw snowflakeObjectMissing(error, home) ?? error;
      } finally {
         slot?.release();
      }
   }

   /** On a managed connection, refuse `tablePath` outside the schemas it may read. */
   private async assertManagedScopeOf(
      environment: Environment,
      connectionName: string,
      tablePath: string,
      dialect: string,
   ): Promise<void> {
      if (!this.isManagedConnection(environment, connectionName)) return;
      await assertManagedTableScope(
         connectionName,
         tablePath,
         dialect,
         this.configuredManagedSchemas(environment, connectionName),
      );
   }

   /**
    * `table` with its columns' native types and collations and its default
    * collation (`include=collations`), read after the table itself, on the
    * path it was read on: a `publisher` proxy reads its remote's table with
    * the same parameter; any other connection is first held to the managed
    * scope and then read from its own catalog (the read holds a DuckDB path
    * to the locked gate's refusal and to the relations the catalog lists).
    * A read that cannot answer, is refused or fails sets
    * `collationUnsupported`, by a reason a caller may see; the table still
    * answers.
    */
   private async withCollations(
      table: ApiTable,
      target: {
         environment: Environment;
         connection: ApiConnection;
         connectionName: string;
         schemaName: string;
         tablePath: string;
         malloyConnection: Connection;
      },
   ): Promise<ApiTable> {
      const { environment, connection, connectionName, malloyConnection } =
         target;
      let read: ColumnCollations | ForwardedCollations;
      try {
         read =
            (await forwardedTableCollations(
               connection,
               target.schemaName,
               target.tablePath,
            )) ??
            (await (async () => {
               await this.assertManagedScopeOf(
                  environment,
                  connectionName,
                  target.tablePath,
                  malloyConnection.dialectName,
               );
               return readColumnCollations({
                  connection: malloyConnection,
                  connectionType: connection.type,
                  tablePath: target.tablePath,
               });
            })());
      } catch (error) {
         const callerSafe =
            error instanceof BadRequestError ||
            error instanceof TableNotFoundError;
         if (!callerSafe) {
            logger.warn("column collations did not read", {
               code: errorCodeOf(error),
            });
         }
         read = {
            method: "catalog",
            asOf: new Date().toISOString(),
            collationUnsupported: callerSafe
               ? withoutCatalogSuggestions((error as Error).message).split(
                    "\n",
                 )[0]
               : "The catalog's collation read failed",
         };
      }
      return mergedCollations(table, read, malloyConnection.dialectName);
   }

   /**
    * Raw SQL against a connection: it serves with no gate, so its access record
    * says `ungated` (docs/authorize.md: the deployment's gateway must block it).
    */
   public async getConnectionQueryData(
      environmentName: string,
      connectionName: string,
      sqlStatement: string,
      options: string,
      packageName: string | undefined,
      metadata: { queryMetadata?: unknown; queryClass?: unknown } | undefined,
      versionId: VersionRef = VersionRef.LATEST,
      identity: AccessIdentity,
      /** Aborted when the client goes away: cancels the statement where the driver allows, and the record says so. */
      clientSignal?: AbortSignal,
   ): Promise<ApiQueryData> {
      return withAccessRecord(
         {
            environment: environmentName,
            package: packageName ?? "",
            connection: connectionName,
            adHoc: true,
            decision: "ungated",
            ...identity,
         },
         clientSignal,
         () =>
            this.runConnectionQueryData(
               environmentName,
               connectionName,
               sqlStatement,
               options,
               packageName,
               metadata,
               versionId,
               clientSignal,
            ),
      );
   }

   private async runConnectionQueryData(
      environmentName: string,
      connectionName: string,
      sqlStatement: string,
      options: string,
      packageName?: string,
      /**
       * The request's per-query metadata fields, unvalidated — this controller is
       * the boundary that turns a bad bag into a 400 rather than letting the
       * connector refuse the statement at dispatch.
       */
      metadata?: { queryMetadata?: unknown; queryClass?: unknown },
      versionId: VersionRef = VersionRef.LATEST,
      clientSignal?: AbortSignal,
   ): Promise<ApiQueryData> {
      await refuseBuiltinEnvironment(
         this.environmentStore,
         environmentName,
         "raw SQL on its connection",
      );
      // Express parses repeated query parameters (?sqlStatement=a&sqlStatement=b)
      // and array-shaped JSON bodies as `string[]`, not `string`. The route
      // handlers up-cast for TypeScript's benefit, so re-validate here at the
      // controller boundary before forwarding to the connector.
      if (typeof sqlStatement !== "string") {
         throw new BadRequestError("sqlStatement must be a string");
      }
      if (
         options !== undefined &&
         options !== null &&
         typeof options !== "string"
      ) {
         throw new BadRequestError("options must be a string");
      }

      // Shed load before any disk / DB work. The env-fetch is cached, so this
      // is an O(1) read on the hot path.
      const environmentForAdmission =
         await this.environmentStore.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
      environmentForAdmission.assertCanAdmitQuery();

      // A managed database or a locked-down DuckDB connection runs one SELECT
      // and nothing else (single_select.ts).
      const singleSelect = this.singleSelectKind(
         environmentForAdmission,
         connectionName,
      );
      // Metering is keyed on `managed`, not on running as a single SELECT: a
      // locked-down DuckDB connection is the deployment's own and no meter's.
      const managed = singleSelect === "managed database";
      if (singleSelect) {
         await assertSingleSelect(connectionName, sqlStatement, singleSelect);
      }
      if (managed) {
         await assertManagedCatalogScope(
            connectionName,
            sqlStatement,
            this.configuredManagedSchemas(
               environmentForAdmission,
               connectionName,
            ),
         );
      }
      // A managed connection is metered (statement_usage.ts): the statement
      // that runs below emits one usage record, whether it answers or fails.
      // One refused above, or by a check before the run, never ran and emits
      // none. A statement that answered emits it once its response is
      // serialized, with the response's size; the finally below covers a
      // response that never is (the row cap refused it).
      let pending: PendingStatementUsage | undefined;
      const metered = async <T extends { rows: unknown[] }>(
         run: () => Promise<T>,
      ): Promise<T> => {
         if (!managed) return run();
         const { result, usage } = await meterStatement(
            {
               environment: environmentName,
               connection: connectionName,
               surface: "sql",
               package: packageName,
               catalog: this.managedCatalog(
                  environmentForAdmission,
                  connectionName,
               ),
            },
            run,
            (answered) => answered.rows.length,
         );
         pending = usage;
         return result;
      };

      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );
      const home = snowflakeHome(environmentForAdmission, connectionName);

      let runSQLOptions: RunSQLOptions = {};
      if (options) {
         // JSON.parse also yields `null`, `42`, `"foo"`, `[1,2,3]`. Anything
         // but a plain object would crash on `.rowLimit` (null) or be mutated
         // and passed to the connector.
         let parsed: unknown;
         try {
            parsed = JSON.parse(options);
         } catch {
            throw new BadRequestError("options must be valid JSON");
         }
         if (
            parsed === null ||
            typeof parsed !== "object" ||
            Array.isArray(parsed)
         ) {
            throw new BadRequestError(
               'options must be a JSON object (e.g. {"rowLimit": 100})',
            );
         }
         runSQLOptions = parsed as RunSQLOptions;
      }
      if (runSQLOptions.abortSignal) {
         // A caller-supplied abortSignal is not supported.
         logger.info("Clearing unsupported abortSignal");
         runSQLOptions.abortSignal = undefined;
      }

      // Per-query metadata. Validated here, not clamped: a raw-SQL caller gets a
      // 400 telling it which property is wrong instead of a statement the
      // connector refuses at dispatch. `options` is forwarded as RunSQLOptions, so
      // a bag can also arrive inside it — validate that one too, and let the
      // documented field win.
      const suppliedMetadata =
         metadata?.queryMetadata ?? runSQLOptions.queryMetadata;
      let requestMetadata: QueryMetadata | undefined;
      let queryClass: QueryClass | undefined;
      try {
         requestMetadata = parseSuppliedQueryMetadata(suppliedMetadata);
         queryClass = parseQueryClass(metadata?.queryClass);
      } catch (error) {
         throw new BadRequestError((error as Error).message);
      }
      const connectionLayers = await this.connectionQueryMetadata(
         environmentName,
         connectionName,
      );
      const resolvedMetadata = mergeQueryMetadata({
         connection: connectionLayers.default,
         enforced: connectionLayers.enforced,
         request: requestMetadata,
         context: {
            // Raw SQL against a connection is platform maintenance unless the
            // caller says otherwise — it is not a modeled query.
            queryClass: queryClass ?? "ops",
            environment: environmentName,
            package: packageName,
            correlationId: mintCorrelationId(),
         },
      });
      runSQLOptions.queryMetadata = resolvedMetadata.metadata;
      const queryCorrelationId = resolvedMetadata.metadata?.query_id ?? null;

      // Two layered caps:
      //   - Row cap (PUBLISHER_MAX_QUERY_ROWS), pushed to the driver as
      //     rowLimit = min(callerLimit, cap+1). cap+1 rows back is the
      //     sentinel for overflow, answered 413. 0 disables it.
      //   - Byte cap (PUBLISHER_MAX_RESPONSE_BYTES), the real memory bound,
      //     since one 10 MB JSON column defeats the row cap. Streaming
      //     connections only: buffered `runSQL` has already allocated.
      // Connectors are trusted to honor rowLimit.
      const maxRows = getMaxQueryRows();
      const maxBytes = getMaxResponseBytes();
      if (maxRows > 0) {
         runSQLOptions.rowLimit = Math.min(
            runSQLOptions.rowLimit ?? maxRows + 1,
            maxRows + 1,
         );
      }

      // Streaming connections go through streamSqlWithBudget so the byte cap
      // fires mid-stream; byte counting on the buffered path would be theatre.
      //
      // runWithQueryTimeout turns a hung query into a 504, and a client that
      // left into a 499; its signal is passed as abortSignal so the driver
      // call is actually cancelled.
      const cancelLabels = {
         surface: "connection_sql",
         dialect: malloyConnection.dialectName,
         signalReachesDriver: true,
      } as const;
      const timeoutArgs = [
         getQueryTimeoutMs(),
         clientSignal,
         cancelLabels,
      ] as const;
      const statements = driverStatements(
         malloyConnection.dialectName,
         sqlStatement,
      );
      try {
         if (isStreamingConnection(malloyConnection)) {
            const streamed = await runWithQueryTimeout(
               async (signal) => {
                  const optionsWithSignal: RunSQLOptions = {
                     ...runSQLOptions,
                     abortSignal: signal,
                  };
                  try {
                     return await metered(() =>
                        runFirstAccepted(statements, (sql) =>
                           streamSqlWithBudget(
                              malloyConnection,
                              sql,
                              optionsWithSignal,
                              { maxRows, maxBytes },
                           ),
                        ),
                     );
                  } catch (error) {
                     // Already classified, with a message written for the caller.
                     if (
                        error instanceof PayloadTooLargeError ||
                        isRaisedRefusal(error)
                     )
                        throw error;
                     if (error instanceof UnreadableRowError) {
                        throw new BadRequestError(
                           `Raw SQL on connection '${connectionName}' ran, but Publisher cannot read the rows it returned. Anything it wrote has taken effect, so do not resend it unchanged. On Postgres these return rows here: a SELECT, VALUES or TABLE; a WITH whose main statement is a SELECT; and an INSERT, UPDATE or DELETE with RETURNING, also under a WITH. A WITH whose CTE writes and whose main statement reads does not: put the write at the top level with RETURNING. A RETURNING write to a table with rules may not either. For SHOW <name>, run SELECT current_setting('<name>'); EXPLAIN is not supported on this route.`,
                        );
                     }
                     // If the timer fired, runWithQueryTimeout replaces this with
                     // a QueryTimeoutError, so this matters only for real driver
                     // failures.
                     throw sqlRunFailure(
                        error,
                        connectionName,
                        environmentForAdmission,
                        home,
                     );
                  }
               },
               ...timeoutArgs,
            );
            const data = JSON.stringify(streamed, bigIntReplacer);
            pending?.emit(responseBytes(data));
            return { data, queryCorrelationId };
         }

         const result = await runWithQueryTimeout(
            async (signal) => {
               const optionsWithSignal: RunSQLOptions = {
                  ...runSQLOptions,
                  abortSignal: signal,
               };
               try {
                  return await metered(() =>
                     runFirstAccepted(statements, (sql) =>
                        // Its rowLimit is the row cap's, set above.
                        // eslint-disable-next-line no-restricted-syntax
                        malloyConnection.runSQL(sql, optionsWithSignal),
                     ),
                  );
               } catch (error) {
                  throw sqlRunFailure(
                     error,
                     connectionName,
                     environmentForAdmission,
                     home,
                  );
               }
            },
            ...timeoutArgs,
         );

         if (maxRows > 0 && result.rows.length > maxRows) {
            // Counted on the buffered path too, so the metric covers every
            // connector, not just streaming ones.
            recordQueryCapExceeded("rows", "connection_sql");
            throw new PayloadTooLargeError(
               `Query returned more than ${maxRows} rows. Refine the query (add a LIMIT or more selective WHERE) or raise PUBLISHER_QUERY_MAX_ROWS.`,
               "rows",
            );
         }

         const data = JSON.stringify(result, bigIntReplacer);
         pending?.emit(responseBytes(data));
         return { data, queryCorrelationId };
      } finally {
         pending?.emit();
      }
   }

   /** Raw SQL like {@link getConnectionQueryData}, so it is recorded as ungated too. */
   public async getConnectionTemporaryTable(
      environmentName: string,
      connectionName: string,
      sqlStatement: string,
      packageName: string | undefined,
      versionId: VersionRef = VersionRef.LATEST,
      identity: AccessIdentity,
      /** Aborted when the client goes away: cancels the statement where the driver allows, and the record says so. */
      clientSignal?: AbortSignal,
   ): Promise<ApiTemporaryTable> {
      return withAccessRecord(
         {
            environment: environmentName,
            package: packageName ?? "",
            connection: connectionName,
            adHoc: true,
            decision: "ungated",
            ...identity,
         },
         clientSignal,
         () =>
            this.runConnectionTemporaryTable(
               environmentName,
               connectionName,
               sqlStatement,
               packageName,
               versionId,
               clientSignal,
            ),
      );
   }

   private async runConnectionTemporaryTable(
      environmentName: string,
      connectionName: string,
      sqlStatement: string,
      packageName?: string,
      versionId: VersionRef = VersionRef.LATEST,
      clientSignal?: AbortSignal,
   ): Promise<ApiTemporaryTable> {
      await refuseBuiltinEnvironment(
         this.environmentStore,
         environmentName,
         "raw SQL on its connection",
      );
      // Re-validated for the same reason as in getConnectionQueryData.
      if (typeof sqlStatement !== "string") {
         throw new BadRequestError("sqlStatement must be a string");
      }

      // `manifestTemporaryTable` runs a real `CREATE TEMPORARY TABLE AS`, so
      // a back-pressured publisher must 503 these like ad-hoc SELECTs.
      const environmentForAdmission =
         await this.environmentStore.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
      environmentForAdmission.assertCanAdmitQuery();

      // A CREATE is not a SELECT: refused on a managed database outright.
      if (this.isManagedConnection(environmentForAdmission, connectionName)) {
         throw new BadRequestError(
            `'${connectionName}' is a managed database: raw SQL on it runs only as a single SELECT, so it cannot create a temporary table.`,
         );
      }
      // On a locked-down DuckDB connection the caller's SQL is one SELECT;
      // the CREATE around it is Publisher's own.
      if (
         this.singleSelectKind(environmentForAdmission, connectionName) ===
         "locked-down DuckDB connection"
      ) {
         await assertSingleSelect(
            connectionName,
            sqlStatement,
            "locked-down DuckDB connection",
         );
      }

      const malloyConnection = await this.getMalloyConnection(
         environmentName,
         connectionName,
         packageName,
         versionId,
      );
      const home = snowflakeHome(environmentForAdmission, connectionName);

      // `manifestTemporaryTable` takes no abortSignal. It runs under the
      // signal as its statement's, which DuckDB's statement gate interrupts;
      // on any other driver the call is raced against the signal, so the
      // response answers at the deadline (504) or the disconnect (499) while
      // the DDL keeps running in the database (cancelling it there needs
      // abort support in `@malloydata/db-*`).
      //
      // runWithQueryTimeout answers any rejection after the abort as the
      // abort, so the abort reason is re-thrown unwrapped.
      return await runWithQueryTimeout(
         async (signal) => {
            try {
               const tableName = await raceStatementAbort(
                  signal,
                  () =>
                     (
                        malloyConnection as PersistSQLResults
                     ).manifestTemporaryTable(sqlStatement),
                  malloyConnection.dialectName,
               );
               return { table: JSON.stringify(tableName) };
            } catch (error) {
               // The timeout wrapper converts this; do not bury it in a
               // ConnectionError.
               if (signal.aborted) throw error;
               throw sqlRunFailure(
                  error,
                  connectionName,
                  environmentForAdmission,
                  home,
               );
            }
         },
         getQueryTimeoutMs(),
         clientSignal,
         {
            surface: "connection_sql",
            dialect: malloyConnection.dialectName,
            signalReachesDriver: false,
         },
      );
   }

   public async testConnectionConfiguration(
      input: ApiConnection & { config?: ApiConnection },
   ): Promise<ApiConnectionStatus> {
      const config = input?.config ?? input;
      return metered(
         "test",
         config?.type,
         () => this.testConfiguration(input),
         (status) => (status.status === "ok" ? "success" : "failed"),
      );
   }

   private async testConfiguration(
      input: ApiConnection & { config?: ApiConnection },
   ): Promise<ApiConnectionStatus> {
      // Some clients wrap the payload as { config: <connection> }; unwrap.
      const connectionConfig: ApiConnection =
         input.config && typeof input.config === "object"
            ? input.config
            : input;

      if (
         !connectionConfig ||
         typeof connectionConfig !== "object" ||
         Object.keys(connectionConfig).length === 0
      ) {
         throw new BadRequestError(
            "Connection configuration is required and cannot be empty",
         );
      }

      if (!connectionConfig.type || typeof connectionConfig.type !== "string") {
         throw new BadRequestError(
            "Connection type is required and must be a string",
         );
      }

      // duckdb/ducklake derive a `<name>.duckdb` filename, so an unsafe name
      // is a 400 rather than a failed test. Other types accept any name; an
      // empty name falls through to the service's missing-name failure.
      if (
         connectionDialectOf(connectionConfig.type)?.fileNamed === true &&
         connectionConfig.name
      ) {
         assertSafePackageName(connectionConfig.name);
      }

      // An attached database's name becomes a DuckDB alias and its S3 region
      // a secret literal: either off its documented pattern is a 400, before
      // any ATTACH is tried.
      try {
         validateConnectionSqlFields(connectionConfig);
         validateReservedAttachNames(connectionConfig);
      } catch (error) {
         throw new BadRequestError((error as Error).message);
      }

      try {
         return await testConnectionConfig(connectionConfig);
      } catch (error) {
         // This server had no database session for the test: 503
         // CONNECTION_POOL_EXHAUSTED, never a failed test.
         const refusal = sessionBrokerRefusal(error);
         if (refusal) throw refusal;
         // The driver's text is the payload, not a leak: the caller supplied
         // this config and is being told why it does not work. Unlike the
         // 500/502 bodies the mapper generalizes, nothing in scope belongs to
         // another tenant or the server; host, port and user came in this
         // request.
         return {
            status: "failed",
            // Defence in depth, NOT the redaction point: testConnectionConfig
            // resolves failures into a ConnectionStatus, so this fires only if
            // it throws before its own catch-all (untestable without a module
            // mock). The redaction that matters is in service/connections/connection.ts.
            errorMessage: redactSecrets(
               `Connection test failed: ${
                  error instanceof Error ? error.message : String(error)
               }`,
            ),
         };
      }
   }

   public async addConnection(
      environmentName: string,
      connectionName: string,
      connectionConfig: ApiConnection,
   ): Promise<{ message: string }> {
      return metered("create", connectionConfig?.type, () =>
         this.createConnection(
            environmentName,
            connectionName,
            connectionConfig,
         ),
      );
   }

   private async createConnection(
      environmentName: string,
      connectionName: string,
      connectionConfig: ApiConnection,
   ): Promise<{ message: string }> {
      if (!connectionConfig || typeof connectionConfig !== "object") {
         throw new BadRequestError("Connection configuration is required");
      }
      // Before anything else: the connection created is the one the URL
      // names, so every check below reads the name that is stored.
      assertBodyNamesPath("connection", connectionName, connectionConfig);
      connectionConfig = { ...connectionConfig, name: connectionName };

      if (!connectionConfig.type) {
         throw new BadRequestError("Connection type is required");
      }

      validateAzureAttachedDatabases(connectionConfig);
      validateAdminAuthoredConnection(connectionName, connectionConfig);

      logger.info(
         `Creating connection "${connectionName}" in environment "${environmentName}"`,
      );

      await this.connectionService.addConnection(
         environmentName,
         connectionName,
         connectionConfig,
      );

      return {
         message: `Connection "${connectionName}" created successfully`,
      };
   }

   public async updateConnection(
      environmentName: string,
      connectionName: string,
      connection: Partial<ApiConnection>,
   ): Promise<{ message: string }> {
      return metered("update", connection?.type, () =>
         this.applyConnectionUpdate(
            environmentName,
            connectionName,
            connection,
         ),
      );
   }

   private async applyConnectionUpdate(
      environmentName: string,
      connectionName: string,
      connection: Partial<ApiConnection>,
   ): Promise<{ message: string }> {
      if (!connection || typeof connection !== "object") {
         throw new BadRequestError("Connection payload is required");
      }

      validateAzureAttachedDatabases(connection);
      validateAdminAuthoredConnection(connectionName, connection);

      logger.info(
         `Updating connection "${connectionName}" in environment "${environmentName}"`,
      );

      await this.connectionService.updateConnection(
         environmentName,
         connectionName,
         connection,
      );

      return {
         message: `Connection "${connectionName}" updated successfully`,
      };
   }

   public async deleteConnection(
      environmentName: string,
      connectionName: string,
   ): Promise<{ message: string }> {
      return metered("delete", undefined, () =>
         this.removeConnection(environmentName, connectionName),
      );
   }

   private async removeConnection(
      environmentName: string,
      connectionName: string,
   ): Promise<{ message: string }> {
      logger.info(
         `Deleting connection "${connectionName}" from environment "${environmentName}"`,
      );

      await this.connectionService.deleteConnection(
         environmentName,
         connectionName,
      );

      return {
         message: `Connection "${connectionName}" deleted successfully`,
      };
   }
}

/**
 * The driver's own message inside a table lookup's failure text, or undefined
 * when the text is not one of the shapes the drivers produce.
 */
export function lookupFailureDriverMessage(
   source: string,
   tablePath: string,
): string | undefined {
   const prefix = `Error fetching schema for ${tablePath}: `;
   if (source.startsWith(prefix)) return source.slice(prefix.length);
   const sqlserverPrefix = `Error fetching schema for table ${tablePath}: `;
   if (source.startsWith(sqlserverPrefix)) {
      return source.slice(sqlserverPrefix.length).replace(/^\d+: /, "");
   }
   return undefined;
}

/**
 * The number of identifiers in a table's `resource` as the connection's
 * listing builds it: `<schema>.<table>`, with a catalog in front where its
 * introspector says so. Undefined for a connection whose tables another
 * server lists (the `publisher` type), or an unregistered type.
 */
export function listedPathDepth(
   connection: ApiConnection,
   schemaName: string,
): number | undefined {
   const introspector = connectionDialectOf(connection.type)?.introspector;
   if (!introspector || introspector.forwardsTableReads) return undefined;
   const catalog = introspector.listedPathHasCatalog?.(connection, schemaName);
   return schemaName.split(".").length + (catalog ? 2 : 1);
}
