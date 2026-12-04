// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table's physical layout after its build, for the build event
 * (`materialization.build.finished`'s `storedTable`): how many live Parquet
 * files it is, their bytes, and their row groups. A query's `storageRead`
 * counts the row groups and files it read; these say how many there were to
 * read.
 *
 * Files and bytes come from the DuckLake catalog (`ducklake_list_files`, data
 * files only, whose sizes the catalog records). Row groups are in no catalog
 * table, so they are read from each file's Parquet footer
 * (`parquet_file_metadata`): one small read per file. An encrypted file's
 * footer cannot be read without its key, so a table with one reports no row
 * groups rather than a count that leaves it out. Inlined rows have no file and
 * count in none of the three.
 */

import { escapeSQL } from "../../duckdb_session_setup";
import { logger } from "../../../logger";
import { errorCodeOf } from "../../../error_code";
import type { ApiConnection } from "../../model";
import {
   DEFAULT_DESTINATION_SCHEMA,
   destinationSchemaOf,
} from "../domain/storage_table_path";
import { withDestinationSession } from "./materialization_build_session";

/** `storedTable` on a build event. */
export interface StoredTableFacts {
   /** Live Parquet data files. */
   files: number;
   /** Their bytes, as the catalog records them. */
   bytes: number;
   /** Row groups over those files; null when a file's footer could not be read. */
   rowGroups: number | null;
}

function rowsOf(result: unknown): Record<string, unknown>[] {
   const rows = (result as { rows?: unknown } | null)?.rows;
   return Array.isArray(rows) ? (rows as Record<string, unknown>[]) : [];
}

function numberOf(value: unknown): number {
   const n = typeof value === "bigint" ? Number(value) : Number(value);
   return Number.isFinite(n) ? n : 0;
}

/** The schema and table a physical name names in its destination. */
export function storedTableName(
   physicalTableName: string,
   destinationConnection: ApiConnection,
): { schema: string; table: string } {
   const dot = physicalTableName.indexOf(".");
   if (dot >= 0) {
      return {
         schema: physicalTableName.slice(0, dot) || DEFAULT_DESTINATION_SCHEMA,
         table: physicalTableName.slice(dot + 1),
      };
   }
   return {
      schema: destinationSchemaOf(destinationConnection),
      table: physicalTableName,
   };
}

/**
 * The statements, run on a session with the destination attached under its
 * own name. The catalog's own listing names each file whole (its data path
 * joined), so the footer read needs no path of its own.
 */
export async function readStoredTableFactsOn(
   session: { runSQL(sql: string): Promise<unknown> },
   destinationName: string,
   schema: string,
   table: string,
): Promise<StoredTableFacts> {
   const files =
      `ducklake_list_files('${escapeSQL(destinationName)}', '${escapeSQL(table)}', ` +
      `schema => '${escapeSQL(schema)}')`;
   // Data columns only: the listing's other columns carry encryption keys.
   const [listed] = rowsOf(
      await session.runSQL(
         "SELECT count(*) AS files, coalesce(sum(data_file_size_bytes), 0) AS bytes, " +
            "count(*) FILTER (WHERE data_file_encryption_key IS NOT NULL) AS encrypted, " +
            `list(data_file) AS paths FROM ${files}`,
      ),
   );
   const fileCount = numberOf(listed?.files);
   const bytes = numberOf(listed?.bytes);
   if (fileCount === 0) return { files: 0, bytes: 0, rowGroups: 0 };
   if (numberOf(listed?.encrypted) > 0) {
      return { files: fileCount, bytes, rowGroups: null };
   }
   const paths = Array.isArray(listed?.paths)
      ? (listed.paths as unknown[]).map(String)
      : [];
   if (paths.length !== fileCount) {
      return { files: fileCount, bytes, rowGroups: null };
   }
   const list = paths.map((p) => `'${escapeSQL(p)}'`).join(", ");
   const [footers] = rowsOf(
      await session.runSQL(
         `SELECT coalesce(sum(num_row_groups), 0) AS row_groups, count(*) AS files ` +
            `FROM parquet_file_metadata([${list}])`,
      ),
   );
   return {
      files: fileCount,
      bytes,
      rowGroups:
         numberOf(footers?.files) === fileCount
            ? numberOf(footers?.row_groups)
            : null,
   };
}

/**
 * The facts of `physicalTableName` in its destination, read in a read-only
 * session of its own. Undefined, logged, when they cannot be read: a build
 * event without them, never a failed build.
 */
export async function readStoredTableFacts(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   environmentPath: string;
   physicalTableName: string;
}): Promise<StoredTableFacts | undefined> {
   const { schema, table } = storedTableName(
      params.physicalTableName,
      params.destinationConnection,
   );
   try {
      return await withDestinationSession(
         {
            destinationName: params.destinationName,
            destinationConnection: params.destinationConnection,
            environmentPath: params.environmentPath,
         },
         { purpose: "view", readOnly: true },
         (session) =>
            readStoredTableFactsOn(
               session,
               params.destinationName,
               schema,
               table,
            ),
      );
   } catch (error) {
      logger.warn(
         "Could not read a stored table's files after its build; its build event carries no storedTable",
         {
            destinationName: params.destinationName,
            code: errorCodeOf(error),
         },
      );
      return undefined;
   }
}
