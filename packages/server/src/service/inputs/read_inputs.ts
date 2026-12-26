// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Reader's read of many inputs, outside any compile: each table's columns
 * and each `.sql()` output's, with their types as the database writes them.
 *
 * A check and a capture read through the same {@link nativeTypes}, so both get
 * the same words for one type. It asks each database's catalog, one statement
 * for as many tables as the dialect allows; a relation that no catalog lists
 * under its own name (a file DuckDB reads, a BigQuery wildcard) is described,
 * which runs nothing. Where no catalog lists a table and nothing can be
 * described (behind a proxy), or the login may not read the catalog, a check
 * reads its schema as a compile does, and has only Malloy's types.
 *
 * {@link readInputs} then says of each input whether it was read, is gone, or
 * could not be read this time. "Gone" is the database's
 * own answer that it does not exist, and is believed only when a second read,
 * a few seconds later, says so too.
 */

import type { Connection, TableSourceDef } from "@malloydata/malloy";
import { databaseBusyMarker } from "../../errors";
import { redactSecrets } from "../../redaction";
import { readTableColumns } from "../materialization";
import { isGone } from "../../relation_errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import {
   type UpstreamSchemaReading,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import { readUpstreamSchemas } from "../materialization";
import { isTableHandle } from "../duckdb/duckdb_file_names";
import { inMetadataLane } from "../sessions/scope";
import { within } from "../core/deadline";
import { runBounded } from "../materialization/domain/bounded_pool";
import {
   malloyColumn,
   type NativeTypeReader,
   type OutputTypes,
} from "./capture";
import { defShape } from "./schema_shape";
import { hasUncachedSchemaRead, uncachedReader } from "./uncached_schema_read";
import { isPseudoColumn, isWildcardTable } from "./contract";
import type { ObservedColumn } from "./judge";
import { columnNamed } from "../materialization/domain/column_diff";

/** Describes a SELECT and runs nothing. */
type DescribeOutput = (
   connection: Connection,
   sql: string,
) => Promise<OutputTypes>;

/** Reads what an input holds now, never an earlier reading. */
interface InputReader extends NativeTypeReader {
   /**
    * A table's columns as Malloy types them, read as a compile reads them but
    * past its cache. Where that can start a warehouse, it reads only when
    * `mayWakeCompute`.
    */
   schema(table: UpstreamTable, mayWakeCompute: boolean): Promise<Reading>;
}

/** How long Malloy's read of one table's schema may take. */
const SCHEMA_READ_MS = 15_000;
/** How many of them run at once. */
const SCHEMA_READS = 4;

/** The types that `connection`'s databases give; it never throws for one input. */
export function nativeTypes(
   connection: (name: string) => Promise<Connection>,
   describe: DescribeOutput,
): InputReader {
   const output = async (name: string, sql: string): Promise<OutputTypes> => {
      let opened: Connection;
      try {
         opened = await connection(name);
      } catch (error) {
         return { failed: messageOf(error), unopened: true };
      }
      try {
         return await describe(opened, sql);
      } catch (error) {
         return { failed: messageOf(error) };
      }
   };
   /** Undefined: its database's catalog lists it. */
   const described = async (
      table: UpstreamTable,
   ): Promise<UpstreamSchemaReading | undefined> => {
      let dialect: string;
      try {
         dialect = (await connection(table.connectionName)).dialectName;
      } catch (error) {
         return { unread: "connection_failed", detail: messageOf(error) };
      }
      const wildcard = isWildcardTable(table.table, dialect);
      if (!wildcard && dialect !== "duckdb") {
         return undefined;
      }
      const read = await output(
         table.connectionName,
         `SELECT * FROM ${table.table}`,
      );
      if ("failed" in read) {
         return {
            unread: read.unopened
               ? "connection_failed"
               : "catalog_query_failed",
            detail: read.failed,
         };
      }
      if ("unsupported" in read) {
         // Its catalog lists a table, and neither a file nor a wildcard.
         return !wildcard && isTableHandle(table.table)
            ? undefined
            : { unread: "unparseable" };
      }
      return { columns: read.columns, dialect };
   };
   return {
      output,
      async schema({ connectionName, table }, mayWakeCompute) {
         let opened: Connection;
         try {
            opened = await connection(connectionName);
         } catch (error) {
            return { notFinished: redactSecrets(messageOf(error)) };
         }
         // Malloy samples rows there, which can start a warehouse.
         if (opened.dialectName === "snowflake" && !mayWakeCompute) {
            return {
               notFinished:
                  "Snowflake's catalog gave no types for this table, and reading its schema can start a warehouse, so only a check that a query, a build or a request waits for reads it.",
            };
         }
         const reads = uncachedReader(opened);
         const read = (tables: Record<string, string>) => {
            if (reads) return reads.tables(tables);
            if (hasUncachedSchemaRead(opened)) {
               return opened.uncachedSchemaRead(tables);
            }
            throw new Error("The connection reads no schema past its cache.");
         };
         try {
            const { schemas, errors } = await within(
               inMetadataLane("upstream", async () => read({ table })),
               SCHEMA_READ_MS,
               () => {
                  throw new Error("The table's schema was not read in time.");
               },
            );
            if (schemas.table) {
               const columns = malloyColumns(schemas.table).filter(
                  (c) => !isPseudoColumn(opened.dialectName, c.name),
               );
               return { columns };
            }
            const why = errors.table ?? "no schema";
            const failed = failedReading(why, "table");
            return "notFinished" in failed && !isForNow(why)
               ? { ...failed, answered: true }
               : failed;
         } catch (error) {
            return { notFinished: redactSecrets(messageOf(error)) };
         }
      },
      async tables(tables) {
         const out: Record<string, UpstreamSchemaReading> = {};
         const listed: UpstreamTable[] = [];
         await Promise.all(
            tables.map(async (table) => {
               const reading = await described(table);
               if (reading) out[upstreamTableKey(table)] = reading;
               else listed.push(table);
            }),
         );
         const read = await readTableColumns({
            tables: listed.map((table) => ({
               key: upstreamTableKey(table),
               connectionName: table.connectionName,
               tableName: table.table,
            })),
            connection,
            foldUnquoted: true,
         });
         for (const [key, table] of read) {
            out[key] =
               "columns" in table
                  ? {
                       columns: table.columns.map((c) => ({
                          name: c.name,
                          nativeType: c.nativeType ?? c.type ?? "",
                       })),
                       ...(table.dialect ? { dialect: table.dialect } : {}),
                    }
                  : {
                       unread: table.unread,
                       ...(table.detail !== undefined
                          ? { detail: table.detail }
                          : {}),
                       ...(table.refused || table.denied
                          ? { refused: true as const }
                          : {}),
                    };
         }
         return out;
      },
   };
}

/** The columns of `schema`, as a capture with no native types has them. */
function malloyColumns(schema: unknown): ObservedColumn[] {
   const { fields } = defShape(schema, "table") as TableSourceDef;
   return fields.map(malloyColumn);
}

/** An input by what its model asks for: a table's path, or a `.sql()` text. */
export interface InputName {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   /**
    * Of a table, the columns that somebody needs to know of. Where its catalog
    * lacks one, which it may hide from the login, Malloy's read is made too.
    */
   columns?: readonly string[];
   /**
    * Whether this read may start a warehouse: a query, a build or a request
    * waits for it. A check that only age starts never may.
    */
   mayWakeCompute?: boolean;
}

/** What one read, or two, found of an input. */
export type Reading =
   | {
        columns: ObservedColumn[];
        /** Why the other read, the catalog's or Malloy's, gave nothing: the database's own error, for the log. */
        unread?: string;
        /** Malloy read them, and the catalog says that there is no such table. */
        notInCatalog?: true;
     }
   /** The database says that it does not exist, as some say of one closed to this login. */
   | {
        gone: true;
        detail?: string;
        /**
         * Only its catalog says so. `malloyAnswered`: Malloy's own read failed
         * by an answer of the database, and not for want of one.
         */
        byCatalogOnly?: { malloyAnswered: boolean };
     }
   /** Nothing is known of it this time; the next read may tell. */
   | {
        notFinished: string;
        /** The database did answer, with an error that will not pass by itself. */
        answered?: true;
     }
   /** A `.sql()` text whose database can describe none: never read again. */
   | { notRechecked: true };

/** How long after a read that found an input gone it is read again: a table may be mid-swap. */
const SECOND_READ_MS = 3_000;

/** What each of `inputs` holds now, in their order. Compiles nothing. */
export async function readInputs(
   types: InputReader,
   inputs: readonly InputName[],
   secondReadMs = SECOND_READ_MS,
): Promise<Reading[]> {
   const first = await readOnce(types, inputs);
   const gone = inputs.flatMap((_, i) => ("gone" in first[i] ? [i] : []));
   if (gone.length === 0) return first;
   await new Promise((resolve) => setTimeout(resolve, secondReadMs));
   const second = await readOnce(
      types,
      gone.map((i) => inputs[i]),
   );
   gone.forEach((i, n) => (first[i] = second[n]));
   return first;
}

async function readOnce(
   types: InputReader,
   inputs: readonly InputName[],
): Promise<Reading[]> {
   const tableOf = ({ connectionName, asked }: InputName): UpstreamTable => ({
      connectionName,
      table: asked,
   });
   const tables = await types.tables(
      inputs.filter((i) => i.kind === "table").map(tableOf),
   );
   const readings = await Promise.all(
      inputs.map(async (input) =>
         input.kind === "table"
            ? tableReading(tables[upstreamTableKey(tableOf(input))], input)
            : outputReading(
                 await types.output(input.connectionName, input.asked),
              ),
      ),
   );
   const unlisted = readings.flatMap((r, i) => ("unlisted" in r ? [i] : []));
   const schemas = await runBounded(
      unlisted.map(
         (i) => () =>
            types.schema(tableOf(inputs[i]), inputs[i].mayWakeCompute === true),
      ),
      SCHEMA_READS,
   );
   const out = readings as Reading[];
   unlisted.forEach((i, n) => {
      const read = schemas[n];
      // A catalog that has no such table has said that it is gone, unless
      // Malloy reads it all the same.
      const { unlisted: why, detail, listed } = readings[i] as Unlisted;
      if (listed) {
         out[i] =
            "columns" in read
               ? { columns: withListed(read.columns, listed) }
               : {
                    columns: listed,
                    unread:
                       "notFinished" in read
                          ? read.notFinished
                          : ("detail" in read && read.detail) || "no schema",
                 };
      } else if (why === "not_found" && "notFinished" in read) {
         out[i] = {
            gone: true,
            byCatalogOnly: { malloyAnswered: read.answered === true },
         };
      } else if (why === "not_found" && "columns" in read) {
         out[i] = { ...read, notInCatalog: true };
      } else if (detail !== undefined && "columns" in read) {
         out[i] = { ...read, unread: redactSecrets(detail) };
      } else out[i] = read;
   });
   return out;
}

/**
 * No catalog lists the table or one of its columns, or none that the login may
 * read; reading it again says the same.
 */
type Unlisted = {
   unlisted: "not_found" | "ambiguous" | "unparseable" | "refused" | "column";
   detail?: string;
   /** With `column`: those that it does list. */
   listed?: ObservedColumn[];
};

/** Each column that Malloy reads or the catalog lists, with the types that they give. */
export const withListed = (
   columns: readonly ObservedColumn[],
   listed: readonly ObservedColumn[],
): ObservedColumn[] => [
   ...withNative(columns, listed),
   ...listed.filter((c) => !columnNamed(columns, c.name)),
];

/** `columns` as Malloy reads them, each with its native type in `listed`. */
const withNative = (
   columns: readonly ObservedColumn[],
   listed: readonly ObservedColumn[],
): ObservedColumn[] =>
   columns.map((c) => {
      const nativeType = columnNamed(listed, c.name)?.nativeType;
      return nativeType === undefined ? c : { ...c, nativeType };
   });

/** What one read of a table found. */
function tableReading(
   read: UpstreamSchemaReading | undefined,
   { columns: needed = [] }: InputName,
): Reading | Unlisted {
   if (!read) return { notFinished: "not read" };
   if ("columns" in read) {
      const { columns, dialect = "" } = read;
      return needed.some(
         (name) =>
            !isPseudoColumn(dialect, name) && !columnNamed(columns, name),
      )
         ? { unlisted: "column", listed: columns }
         : { columns };
   }
   const { unread } = read;
   if (read.refused) {
      return { unlisted: "refused", detail: read.detail ?? unread };
   }
   if (
      unread === "not_found" ||
      unread === "ambiguous" ||
      unread === "unparseable"
   ) {
      return { unlisted: unread };
   }
   const why = read.detail ?? unread;
   return read.unread === "catalog_query_failed"
      ? failedReading(why, "table")
      : { notFinished: redactSecrets(why) };
}

function outputReading(read: OutputTypes): Reading {
   if ("columns" in read) return { columns: read.columns };
   if ("unsupported" in read) return { notRechecked: true };
   return read.unopened
      ? { notFinished: redactSecrets(read.failed) }
      : failedReading(read.failed, "sql");
}

const isForNow = (why: string): boolean =>
   databaseBusyMarker(why) !== undefined || isTransientDatabaseMessage(why);

function failedReading(why: string, kind: InputName["kind"]): Reading {
   return !isForNow(why) && isGone(why, kind)
      ? { gone: true, detail: redactSecrets(why) }
      : { notFinished: redactSecrets(why) };
}

const messageOf = (error: unknown): string =>
   error instanceof Error ? error.message : String(error);

/**
 * {@link nativeTypes} for a version published before 0.31.0: a table's types
 * are read as 0.30.x read them. The addresses of its stored tables hold them,
 * and those do not move.
 */
export function typesBefore031(
   connection: (name: string) => Promise<Connection>,
   describe: DescribeOutput,
): InputReader {
   return {
      ...nativeTypes(connection, describe),
      tables: (tables) =>
         readUpstreamSchemas({
            tables,
            connection,
            refresh: true,
            // What is read now or nothing, and no plan learns of it.
            keepLastOnFailure: false,
            recordReading: false,
         }),
   };
}
