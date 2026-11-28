// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The connection resource's two read-only metadata operations, answered by a
 * direct connection from its own catalog: a table's column metadata (each
 * column's native type and collation, and the default collation) and its
 * stats (row count, bytes, last modified).
 *
 * Column metadata is the bind's own read ({@link readOneTable}), the one a
 * build's column contract is captured from, so it answers what a build would
 * record. Stats and the default collation are catalog statements of their
 * own (`warehouse_sql.ts`: `tableStatsRead`, `defaultCollationRead`). On
 * BigQuery, an account refused a dataset's `INFORMATION_SCHEMA` (scoped to
 * the dataset with data access only) is answered from the table's own
 * `tables.get` (`bigquery_table_get.ts`), with the same identities.
 *
 * Every answer carries `method` and `asOf`; a band appears only on an
 * estimate (Postgres `reltuples`); a connection whose dialect is not read
 * answers `unsupported` with a reason, and Snowflake answers types with
 * `collationUnsupported`, since it has no collation reader. No field holds a
 * row value. A table that is not there throws {@link TableNotFoundError}; a
 * catalog read that fails throws, its driver text logged and never returned.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { TableNotFoundError } from "../../../errors";
import { logger } from "../../../logger";
import { bigqueryTableGet } from "../../bigquery_table_get";
import { connectionTypeOf } from "../../connection_type";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import { tablePathParts } from "../../quoting";
import {
   bigqueryTableGetColumns,
   collationOf,
   type TableCollations,
} from "../domain/collation";
import { capabilitiesOf } from "../domain/dialect";
import { isStringNativeType } from "../stored_column_types";
import { readOneTable } from "./database_column_read";
import { NATIVE_SCHEMA_ROW_LIMIT } from "./database_native_types";
import {
   catalogInstant,
   catalogNumber,
   defaultCollationRead,
   readsCollations,
   readsTableMetadata,
   type StatsNumbers,
   tableStatsRead,
} from "./warehouse_sql";

export type TableColumnMetadata = components["schemas"]["TableColumnMetadata"];
export type TableStats = components["schemas"]["TableStats"];
type ColumnNativeMetadata = components["schemas"]["ColumnNativeMetadata"];

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;
type Row = Record<string, unknown>;

/** What a read needs: the connection, its configured type, and the table. */
interface TableMetadataRequest {
   connection: ReadConnection;
   /** The connection's configured type (`ducklake`, `motherduck`, …). */
   connectionType?: string;
   /** The table's path, dot-separated, as a listing's `resource` names it. */
   tablePath: string;
   /** The clock `asOf` reads; a spec's. */
   now?: () => Date;
}

/**
 * A catalog read's failure that says the table is not there: DuckDB's
 * `DESCRIBE` of a missing table fails rather than reading empty.
 */
const TABLE_MISSING = /\bdoes not exist\b|\bnot found\b/i;

/** When the answer is read, as `asOf` carries it. */
function asOfOf(request: TableMetadataRequest): string {
   return (request.now ?? (() => new Date()))().toISOString();
}

/** The answer of a connection whose dialect is not read. */
function unsupported(
   request: TableMetadataRequest,
   operation: string,
): {
   status: "unsupported";
   reason: string;
   resource: string;
   method: "catalog";
   asOf: string;
} {
   const type =
      request.connectionType ??
      connectionTypeOf(request.connection) ??
      request.connection.dialectName;
   return {
      status: "unsupported",
      reason: `${operation} is not read for ${type} connections`,
      resource: request.tablePath,
      method: "catalog",
      asOf: asOfOf(request),
   };
}

/** Whether `dialect` is BigQuery's, whose collations are read per dataset. */
function readsPerDataset(dialect: string): boolean {
   return capabilitiesOf(dialect).stringCollation === "dataset";
}

/**
 * The table's column metadata: each column's native type and, where the
 * engine's collations are read, its collation identity (null for a column
 * that is not a string) and the default collation.
 */
export async function readColumnMetadata(
   request: TableMetadataRequest,
): Promise<TableColumnMetadata> {
   const { connection, tablePath } = request;
   const dialect = connection.dialectName;
   if (!readsTableMetadata(dialect)) {
      return unsupported(request, "Column metadata");
   }
   const asOf = asOfOf(request);
   const { columns: read, collations } = await readOneTable(
      connection,
      tablePath,
   );
   const catalogFailed =
      "unread" in read
         ? read.unread !== "not_found" && read.unread !== "unparseable"
         : !collations;
   if (readsPerDataset(dialect) && catalogFailed) {
      // An account scoped to a dataset with data access only is refused its
      // INFORMATION_SCHEMA, and may still read the table's own metadata.
      const viaTableGet = await bigqueryTableGetMetadata(request, asOf);
      if (viaTableGet) return viaTableGet;
   }
   if ("unread" in read) {
      if (
         read.unread === "not_found" ||
         read.unread === "unparseable" ||
         TABLE_MISSING.test(read.detail ?? "")
      ) {
         throw new TableNotFoundError(`Table ${tablePath} not found`);
      }
      logger.warn("column metadata did not read", {
         tablePath,
         unread: read.unread,
         detail: read.detail,
      });
      throw new Error(
         `The catalog read of table ${tablePath} failed (${read.unread})`,
      );
   }
   const base = {
      status: "answered" as const,
      resource: tablePath,
      method: "catalog" as const,
      asOf,
   };
   const typed = read.columns.map((c) => ({
      name: c.name,
      nativeType: c.nativeType ?? c.type ?? "",
      ...(c.storedAsDouble ? { storedAsDouble: true } : {}),
   }));
   if (!readsCollations(dialect) || !collations) {
      return {
         ...base,
         columns: typed,
         collationUnsupported: readsCollations(dialect)
            ? "The catalog's collation read failed"
            : `Collations are not read for ${dialect} connections`,
      };
   }
   return {
      ...base,
      columns: typed.map((c) => withCollation(c, collations, dialect)),
      defaultCollation: await defaultCollationOf(
         connection,
         tablePath,
         collations,
      ),
   };
}

/**
 * BigQuery's column metadata from `tables.get`, read with the catalog
 * read's identities (`bigqueryTableGetColumns`), or undefined when that call
 * fails too.
 */
async function bigqueryTableGetMetadata(
   request: TableMetadataRequest,
   asOf: string,
): Promise<TableColumnMetadata | undefined> {
   const dialect = request.connection.dialectName;
   const parts = tablePathParts(request.tablePath, dialect);
   if (!parts) return undefined;
   try {
      const read = bigqueryTableGetColumns(
         await bigqueryTableGet(request.connection, parts),
      );
      if (read.columns.length === 0) return undefined;
      return {
         status: "answered",
         resource: request.tablePath,
         method: "catalog",
         asOf,
         columns: read.columns.map((c) =>
            withCollation(c, read.collations, dialect),
         ),
         defaultCollation: read.defaultCollation,
      };
   } catch (err) {
      logger.warn("tables.get did not read", {
         tablePath: request.tablePath,
         err,
      });
      return undefined;
   }
}

/** `column` with its collation identity, null for a column that is not a string. */
function withCollation(
   column: ColumnNativeMetadata,
   collations: TableCollations,
   dialect: string,
): ColumnNativeMetadata {
   const string =
      !column.storedAsDouble && isStringNativeType(column.nativeType, dialect);
   return {
      ...column,
      collation: string ? collationOf(collations, column.name) : null,
   };
}

/**
 * The collation a string compares under when its column declares none, as
 * an identity, or null when it did not read (`defaultCollationRead`).
 */
async function defaultCollationOf(
   connection: ReadConnection,
   tablePath: string,
   collations: TableCollations,
): Promise<string | null> {
   const parts = tablePathParts(tablePath, connection.dialectName) ?? [];
   const read = defaultCollationRead(connection.dialectName, parts);
   if (read === "fromCollations") return collations.defaultCollation ?? null;
   if (!read) return null;
   try {
      return read.judge(await catalogRows(connection, read.sql));
   } catch (err) {
      logger.warn("default collation did not read", { tablePath, err });
      return null;
   }
}

/** Rows of Publisher's own catalog read, admitted past a locked DuckDB gate. */
async function catalogRows(
   connection: ReadConnection,
   sql: string,
): Promise<Row[]> {
   const result = await runAsInternalStatement(sql, () =>
      connection.runSQL(sql, { rowLimit: NATIVE_SCHEMA_ROW_LIMIT }),
   );
   return (result.rows ?? []) as Row[];
}

/** The table's row count, bytes and last modification, from its catalog. */
export async function readTableStats(
   request: TableMetadataRequest,
): Promise<TableStats> {
   const { connection, tablePath } = request;
   const dialect = connection.dialectName;
   if (!readsTableMetadata(dialect)) return unsupported(request, "Table stats");
   const parts = tablePathParts(tablePath, dialect);
   const read = parts ? tableStatsRead(dialect, parts) : undefined;
   if (!parts || !read) {
      throw new TableNotFoundError(`Table ${tablePath} not found`);
   }
   const base = {
      status: "answered" as const,
      resource: tablePath,
      asOf: asOfOf(request),
   };
   let rows: Row[];
   try {
      rows = await catalogRows(connection, read.sql);
   } catch (err) {
      // BigQuery: an account refused the dataset's `__TABLES__` may still
      // read the table's own metadata.
      const viaTableGet = readsPerDataset(dialect)
         ? await bigqueryTableGetStats(connection, parts)
         : undefined;
      if (!viaTableGet) throw err;
      return { ...base, method: "catalog", ...viaTableGet };
   }
   const found = read.read(rows);
   if (found === "not_found") {
      throw new TableNotFoundError(`Table ${tablePath} not found`);
   }
   if (found === "ambiguous") {
      throw new TableNotFoundError(
         `Table ${tablePath} names more than one table; qualify it`,
      );
   }
   return { ...base, method: read.method, ...found };
}

/** BigQuery's stats from `tables.get`, or undefined when that call fails. */
async function bigqueryTableGetStats(
   connection: ReadConnection,
   parts: readonly string[],
): Promise<StatsNumbers | undefined> {
   try {
      const table = await bigqueryTableGet(connection, parts);
      return {
         rowCount: catalogNumber(table.numRows),
         bytes: catalogNumber(table.numBytes),
         lastModified: catalogInstant(table.lastModifiedTime),
      };
   } catch {
      return undefined;
   }
}
