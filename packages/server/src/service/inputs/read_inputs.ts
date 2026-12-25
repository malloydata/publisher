// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Reader's read of many inputs, outside any compile: each table's columns
 * and each `.sql()` output's, with their types as the database writes them.
 *
 * A check and a capture read through the same {@link NativeTypes}, so both get
 * the same words for one type. It asks each database's catalog, one statement
 * for as many tables as the dialect allows; a relation that no catalog lists
 * under its own name (a file DuckDB reads, a BigQuery wildcard) is described,
 * which runs nothing.
 *
 * {@link readInputs} then says of each input whether it was read, is gone,
 * cannot be listed, or could not be read this time. "Gone" is the database's
 * own answer that it does not exist, and is believed only when a second read,
 * a few seconds later, says so too.
 */

import type { Connection } from "@malloydata/malloy";
import { databaseBusyMarker } from "../../errors";
import { redactSecrets } from "../../redaction";
import { readTableColumns } from "../materialization";
import { isGone } from "../../relation_errors";
import { isTransientDatabaseMessage } from "../../transient_database_errors";
import {
   type UpstreamSchemaReading,
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../materialization/domain/upstream_schemas";
import type { ObservedColumn } from "./judge";

/**
 * A SELECT's output as its database types it; `unsupported` where the
 * database has no describe that runs nothing; or why it failed this time.
 */
type OutputTypes =
   | { columns: ObservedColumn[] }
   | { unsupported: true }
   /** `unopened`: the connection itself did not open, so nothing was asked. */
   | { failed: string; unopened?: true };

/** Describes a SELECT and runs nothing. */
type DescribeOutput = (
   connection: Connection,
   sql: string,
) => Promise<OutputTypes>;

/** Reads the types of tables and of `.sql()` outputs, now: never an earlier reading. */
export interface NativeTypes {
   /** Each table's reading, by `upstreamTableKey`. */
   tables(tables: readonly UpstreamTable[]): Promise<UpstreamSchemaReadings>;
   output(connectionName: string, selectStr: string): Promise<OutputTypes>;
}

/** The types that `connection`'s databases give; it never throws for one input. */
export function nativeTypes(
   connection: (name: string) => Promise<Connection>,
   describe: DescribeOutput,
): NativeTypes {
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
      const wildcard = isWildcard(table.table, dialect);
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
      if ("unsupported" in read) return { unread: "unparseable" };
      return {
         // Malloy's driver gives a wildcard this column; `SELECT *` does not.
         columns: wildcard
            ? [...read.columns, { name: "_TABLE_SUFFIX", nativeType: "STRING" }]
            : read.columns,
         dialect,
      };
   };
   return {
      output,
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

/** Whether `path` is a BigQuery wildcard table, by the rule Malloy's driver has. */
const isWildcard = (path: string, dialect: string): boolean =>
   dialect === "standardsql" && /\*`?$/.test(path);

/** An input by what its model asks for: a table's path, or a `.sql()` text. */
export interface InputName {
   connectionName: string;
   kind: "table" | "sql";
   asked: string;
}

/** What one read, or two, found of an input. */
export type Reading =
   | { columns: ObservedColumn[] }
   /** The database says that it does not exist, as some say of one closed to this login. */
   | { gone: true; detail?: string }
   /**
    * Its database does not list its columns, and reading again changes
    * nothing: its name is in more than one schema, or gives no catalog to
    * ask, or the login may not read the catalog. It may well be there.
    */
   | { notListable: string }
   /** Nothing is known of it this time; the next read may tell. */
   | { notFinished: string }
   /** A `.sql()` text whose database can describe none: never read again. */
   | { notRechecked: true };

/** How long after a read that found an input gone it is read again: a table may be mid-swap. */
const SECOND_READ_MS = 3_000;

/** What each of `inputs` holds now, in their order. Compiles nothing. */
export async function readInputs(
   types: NativeTypes,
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
   types: NativeTypes,
   inputs: readonly InputName[],
): Promise<Reading[]> {
   const tableOf = ({ connectionName, asked }: InputName): UpstreamTable => ({
      connectionName,
      table: asked,
   });
   const tables = await types.tables(
      inputs.filter((i) => i.kind === "table").map(tableOf),
   );
   return Promise.all(
      inputs.map(async (input) =>
         input.kind === "table"
            ? tableReading(tables[upstreamTableKey(tableOf(input))])
            : outputReading(
                 await types.output(input.connectionName, input.asked),
              ),
      ),
   );
}

/** What one read of a table found. */
export function tableReading(read: UpstreamSchemaReading | undefined): Reading {
   if (!read) return { notFinished: "not read" };
   if ("columns" in read) return { columns: read.columns };
   if (read.unread === "not_found") return { gone: true };
   const why = read.detail ?? read.unread;
   if (
      read.refused ||
      read.unread === "ambiguous" ||
      read.unread === "unparseable"
   ) {
      return { notListable: redactSecrets(why) };
   }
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

function failedReading(why: string, kind: InputName["kind"]): Reading {
   const forNow =
      databaseBusyMarker(why) !== undefined || isTransientDatabaseMessage(why);
   return !forNow && isGone(why, kind)
      ? { gone: true, detail: redactSecrets(why) }
      : { notFinished: redactSecrets(why) };
}

const messageOf = (error: unknown): string =>
   error instanceof Error ? error.message : String(error);
