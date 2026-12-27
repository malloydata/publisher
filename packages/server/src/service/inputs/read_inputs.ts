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
 * which runs nothing. Where that does not tell that each column is as the
 * contracts have it (judge.ts, `isToldByCatalog`), a check reads the schema as
 * a compile does too, and has Malloy's types. So it does where nothing can be
 * described (behind a proxy) or the login may not read the catalog. But on a
 * direct connection no read here runs a `.sql()` text: where Malloy's would,
 * the describe alone tells (text_schema_reads.ts).
 *
 * {@link readInputs} then says of each input whether it was read, is gone, or
 * could not be read this time. "Gone" is the database's
 * own answer that it does not exist, and who asks believes it only when a
 * second read, a few seconds later, says so too (connection_checks.ts).
 */

import { trackBackgroundWork } from "../core/background_work";
import type { Connection } from "@malloydata/malloy";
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
import {
   catalogConnection,
   connectionTypeOf,
   managedSchemasOf,
} from "../connections/connection_type";
import { managedCatalogRefusal } from "../connections/managed_catalog_scope";
import {
   publishedSqlAsRead,
   sqlAsModelWrites,
} from "../extracts/extract_binding";
import { inMetadataLane } from "../sessions/scope";
import { within } from "../core/deadline";
import { runBounded } from "../materialization/domain/bounded_pool";
import {
   malloyColumn,
   type NativeTypeReader,
   type OutputTypes,
} from "./capture";
import type { Field } from "./duckdb_contract_types";
import { defShape, takeUnnamedTypes } from "./schema_shape";
import { hasUncachedSchemaRead, uncachedReader } from "./uncached_schema_read";
import { isWildcardTable } from "./contract";
import {
   isToldByCatalog,
   type NeededColumn,
   type ObservedColumn,
} from "./judge";
import { columnNamed } from "../materialization/domain/column_diff";
import { malloysTypeOf, mayReadTextSchema } from "./text_schema_reads";

/** Describes a SELECT and runs nothing. */
type DescribeOutput = (
   connection: Connection,
   sql: string,
) => Promise<OutputTypes>;

/** Reads what an input holds now, never an earlier reading. */
interface InputReader extends NativeTypeReader {
   /**
    * The columns of a table or of a `.sql()` text as Malloy types them, read
    * as a compile reads them but past its cache. Where that can start a
    * warehouse, it reads only when `mayWakeCompute`. Of a text that only a
    * describe may tell of, it reads nothing, and says on which dialect.
    */
   schema(input: InputName): Promise<Reading | { describedOnly: string }>;
   output(connectionName: string, sql: string): Promise<Described>;
}

type Described = OutputTypes & { dialect?: string };

const isBehindProxy = (connection: Connection): boolean =>
   connectionTypeOf(connection) === "publisher";

const SELECT_ALL = "SELECT * FROM ";

/** How long Malloy's read of one table's schema may take. */
const SCHEMA_READ_MS = 15_000;
/** How many of them run at once. */
const SCHEMA_READS = 4;

/** The types that `connection`'s databases give; it never throws for one input. */
export function nativeTypes(
   connectionNamed: (name: string) => Promise<Connection>,
   describe: DescribeOutput,
   /** Whether what is asked is in a contract, and so what a publish admitted. */
   isOfContract = false,
): InputReader {
   const connection = (name: string) =>
      catalogConnection(connectionNamed(name));
   /** `sql` with the names that `opened` itself has for what it reads. */
   const asRead = async (opened: Connection, sql: string): Promise<string> => {
      if (!managedSchemasOf(opened)) return sql;
      const moved = await (isOfContract
         ? publishedSqlAsRead(sql, opened.name)
         : sqlAsModelWrites(
              sql,
              await connectionNamed(opened.name),
              opened.name,
           ));
      // SQL that cannot be read fails where it is sent.
      return "sql" in moved ? moved.sql : sql;
   };
   const pathAsRead = async (opened: Connection, path: string) =>
      (await asRead(opened, SELECT_ALL + path)).slice(SELECT_ALL.length);
   const output = async (name: string, sql: string): Promise<Described> => {
      let opened: Connection;
      try {
         opened = await connection(name);
      } catch (error) {
         return { failed: messageOf(error), unopened: true };
      }
      try {
         const text = await asRead(opened, sql);
         // A describe is not held to them by the connection, as a schema read is.
         const schemas = managedSchemasOf(opened);
         const refused =
            schemas &&
            (await managedCatalogRefusal(text, opened.name, schemas));
         if (refused) return { failed: refused };
         return {
            ...(await describe(opened, text)),
            dialect: opened.dialectName,
         };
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
      const read = await output(table.connectionName, SELECT_ALL + table.table);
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
      async schema({ connectionName, kind, asked, mayWakeCompute }) {
         let opened: Connection;
         try {
            opened = await connection(connectionName);
         } catch (error) {
            return { notFinished: redactSecrets(messageOf(error)) };
         }
         const { dialectName } = opened;
         if (
            kind === "sql" &&
            !mayReadTextSchema(dialectName, isBehindProxy(opened))
         ) {
            return { describedOnly: dialectName };
         }
         // Malloy samples rows there, which can start a warehouse.
         if (dialectName === "snowflake" && !mayWakeCompute) {
            return {
               notFinished:
                  "Snowflake's own types do not tell how this input stands, and reading its schema can start a warehouse, so only a check for a build, a request or a query that runs on this connection reads it.",
            };
         }
         const reads = uncachedReader(opened);
         const fresh = hasUncachedSchemaRead(opened) ? opened : undefined;
         const read = async (): Promise<{
            schema?: unknown;
            error?: string;
         }> => {
            if (!reads && !fresh) {
               throw new Error(
                  "The connection reads no schema past its cache.",
               );
            }
            if (kind === "table") {
               const tables = { table: await pathAsRead(opened, asked) };
               const { schemas, errors } = await (reads
                  ? reads.tables(tables)
                  : fresh!.uncachedSchemaRead(tables));
               return { schema: schemas.table, error: errors.table };
            }
            const sentence = {
               connection: connectionName,
               selectStr: await asRead(opened, asked),
            };
            const { structDef, error } = await (reads
               ? reads.sql(sentence)
               : fresh!.uncachedSqlRead(sentence));
            return { schema: structDef, error };
         };
         try {
            const { schema, error } = await within(
               inMetadataLane("upstream", () => trackBackgroundWork(read)),
               SCHEMA_READ_MS,
               () => {
                  throw new Error("Its schema was not read in time.");
               },
            );
            return schema
               ? { columns: malloyColumns(schema, kind) }
               : failedReading(error ?? "no schema", kind);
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
            onlyReadable: true,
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

/** The columns of `schema`, with their types and members as a contract's schema holds them. */
export function malloyColumns(
   schema: unknown,
   kind: InputName["kind"],
): ObservedColumn[] {
   const { fields } = structuredClone(
      defShape(schema, kind === "table" ? "table" : "sql_select"),
   ) as { fields: Field[] };
   return fields.map(malloysColumn);
}

function malloysColumn(field: Field): ObservedColumn {
   takeUnnamedTypes(field);
   const { rawType, fields, elementTypeDef } = field;
   return {
      ...malloyColumn(field as Parameters<typeof malloyColumn>[0]),
      ...(rawType !== undefined ? { rawType } : {}),
      ...(fields !== undefined ? { fields } : {}),
      ...(elementTypeDef !== undefined ? { elementTypeDef } : {}),
   };
}

/** `column` as a describe gave it, with what Malloy makes of its type. */
function describedColumn(
   column: { name: string; nativeType: string },
   dialect: string,
): ObservedColumn {
   const type = malloysTypeOf(column.nativeType, dialect);
   return type
      ? { ...malloysColumn({ ...type, name: column.name } as Field), ...column }
      : column;
}

/**
 * The version of this reader. An observation counts only under the one it was
 * made by, so a change of the words that a type is read as raises it: every
 * input is then checked again before its next live read.
 */
export const READER_VERSION = 1;

/** An input by what its model asks for: a table's path, or a `.sql()` text. */
export interface InputName {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
   /**
    * The columns that somebody needs to know of, as each contract has them.
    * Where what the database lists does not tell of one, Malloy's read is made
    * too.
    */
   columns?: readonly NeededColumn[];
   /**
    * Whether this read may start a warehouse. The checker says so, by who
    * waits for it; a check that runs beside a query never may.
    */
   mayWakeCompute?: boolean;
}

/** What one read found of an input. */
export type Reading =
   | {
        columns: ObservedColumn[];
        /** Why the database gave none of its own types, where the login may not have them: its error, for the log. */
        refused?: string;
        /** Malloy read them, and the catalog says that there is no such table. */
        notInCatalog?: true;
        /**
         * A text that Malloy's read would run: only a describe tells of it, of
         * no column where there is none.
         */
        byDescribe?: true;
     }
   /** The database says that it does not exist, as some say of one closed to this login. */
   | { gone: true; detail?: string }
   /**
    * Not all that it needs was read this time, so it stands as it did, but for
    * what the catalog alone says: `listed`, null where it lists no such table.
    */
   | {
        notFinished: string;
        listed?: { name: string; nativeType: string }[] | null;
     };

/**
 * What each of `inputs` holds now, in their order, by one read. Compiles
 * nothing. `gone` is not believed yet: a table may be mid-swap, so who asks
 * reads it again a little later (connection_checks.ts).
 */
export async function readInputs(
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
                 input,
              ),
      ),
   );
   const unlisted = readings.flatMap((r, i) => ("unlisted" in r ? [i] : []));
   const schemas = await runBounded(
      unlisted.map((i) => () => types.schema(inputs[i])),
      SCHEMA_READS,
   );
   const out = readings as Reading[];
   unlisted.forEach((i, n) => {
      const read = schemas[n];
      const { unlisted: why, detail, listed } = readings[i] as Unlisted;
      if ("describedOnly" in read) {
         out[i] = {
            columns: (listed ?? []).map((c) =>
               describedColumn(c, read.describedOnly),
            ),
            byDescribe: true,
            ...(detail !== undefined ? { refused: redactSecrets(detail) } : {}),
         };
      } else if ("notFinished" in read && (listed || why === "not_found")) {
         out[i] = { ...read, listed: listed ?? null };
      } else if (!("columns" in read)) out[i] = read;
      else if (listed) out[i] = { columns: withListed(read.columns, listed) };
      else if (why === "not_found") out[i] = { ...read, notInCatalog: true };
      else if (detail !== undefined) {
         out[i] = { ...read, refused: redactSecrets(detail) };
      } else out[i] = read;
   });
   return out;
}

/** What the database lists, if anything, does not tell all that is asked. */
type Unlisted = {
   unlisted: "not_found" | "ambiguous" | "unparseable" | "refused" | "column";
   detail?: string;
   /** With `column`: those that it does list. */
   listed?: { name: string; nativeType: string }[];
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

/**
 * What a capture learned of a `.sql()` text, as a check would have it: `columns`
 * as the compile read them, and those that a describe gave.
 */
export const textReading = (
   dialect: string,
   columns: readonly ObservedColumn[],
   described: readonly { name: string; nativeType: string }[],
): Reading =>
   described.length > 0 && !mayReadTextSchema(dialect, false)
      ? {
           columns: described.map((c) => describedColumn(c, dialect)),
           byDescribe: true,
        }
      : { columns: withListed(columns, described) };

const listedReading = (
   {
      columns,
      dialect = "",
   }: { columns: { name: string; nativeType: string }[]; dialect?: string },
   { columns: needed = [] }: InputName,
): Reading | Unlisted =>
   needed.every((want) => isToldByCatalog(want, columns, dialect))
      ? { columns }
      : { unlisted: "column", listed: columns };

/** What one read of a table found. */
function tableReading(
   read: UpstreamSchemaReading | undefined,
   input: InputName,
): Reading | Unlisted {
   if (!read) return { notFinished: "not read" };
   if ("columns" in read) return listedReading(read, input);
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

function outputReading(read: Described, input: InputName): Reading | Unlisted {
   if ("columns" in read) return listedReading(read, input);
   if ("unsupported" in read) return { unlisted: "unparseable" };
   if (read.unopened) return { notFinished: redactSecrets(read.failed) };
   const failed = failedReading(read.failed, "sql");
   // Any other answer may be of the describe alone.
   return "gone" in failed || isForNow(read.failed)
      ? failed
      : { unlisted: "refused", detail: read.failed };
}

/** Whether the database had no room, or was not reached, so that a later read may be answered. */
export const isForNow = (why: string): boolean =>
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
            connection: (name) => catalogConnection(connection(name)),
            refresh: true,
            // What is read now or nothing, and no plan learns of it.
            keepLastOnFailure: false,
            recordReading: false,
         }),
   };
}
