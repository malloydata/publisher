// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiler is given: schemas, and no way to run SQL.
 *
 * A compile looks each connection up by name and asks it for schemas. A
 * `SchemaSource` answers from the schemas it holds ({@link HeldSchemas}: a
 * contract's, or ones already read); whoever makes it says what a read it does
 * not hold gets ({@link OnMiss}). It hands out nothing else of the
 * connection, so a query run on its runtime fails instead of reaching a
 * database.
 */

import {
   sqlKey,
   type Connection,
   type FetchSchemaOptions,
   type InfoConnection,
   type LookupConnection,
   type SQLSourceDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { refusedByPublisher } from "../core/own_refusal";
import {
   markUnread,
   nextRefreshTimestamp,
   readSqlSchema,
   readTableSchemas,
   type SchemaAnswers,
} from "./schema_reader";

/** The schemas held for one connection. Undefined is a miss; `refused` is an answer. */
export interface HeldSchemas {
   table(path: string):
      | { schema: TableSourceDef }
      /** `unfinished`: another setting of the connection may let it answer. */
      | { refused: string; unfinished?: true }
      | undefined;
   sql(selectStr: string): HeldText | Promise<HeldText>;
}

type HeldText = { schema: SQLSourceDef } | { refused: string } | undefined;

/** One read a capture made: what was asked, and what the database answered. */
export type CapturedRead = {
   connectionName: string;
   /** Publisher itself refused it: no database was asked, and none can allow it. */
   isForbidden?: true;
} & (
   | { kind: "table"; path: string; schema?: TableSourceDef; error?: string }
   | { kind: "sql"; selectStr: string; schema?: SQLSourceDef; error?: string }
);

/**
 * Reads a miss from the database and records nothing. Temporary: it is for
 * the compiles that still take a package's own connections, each listed in
 * schema_read_sites.spec.ts, and goes when they take a `SchemaSource`. Only a
 * compile over a contract names it: a version without one still compiles on
 * its plain connections, and names nothing.
 */
export const READ_LIVE_UNRECORDED: unique symbol = Symbol(
   "read live, unrecorded",
);

/**
 * What a read that is not held gets: an error, or a read of the database that
 * is recorded. `capture` stores the read, and the compile is then answered
 * from what is held, never with what the database said: so the record and the
 * answer cannot differ. Such a read passes over what the connection remembers: a
 * contract says how the database is now.
 */
export type OnMiss =
   | "error"
   | { capture: (read: CapturedRead) => void }
   | typeof READ_LIVE_UNRECORDED;

export class SchemaSource {
   readonly #lookup: (name?: string) => Promise<InfoConnection>;
   readonly #held: (connection: InfoConnection) => HeldSchemas;
   readonly #onMiss: OnMiss;

   /** `lookup` finds each connection a compile names, or throws for one it does not know. */
   constructor(
      lookup: (name?: string) => Promise<InfoConnection>,
      held: (connection: InfoConnection) => HeldSchemas,
      onMiss: OnMiss,
   ) {
      this.#lookup = lookup;
      this.#held = held;
      this.#onMiss = onMiss;
   }

   /**
    * The connections to make a Malloy runtime with. Malloy types a runtime's
    * connections as able to run SQL; these are not, and a compile never asks.
    */
   get connections(): LookupConnection<Connection> {
      return {
         lookupConnection: async (name?: string) => {
            const connection = await this.#lookup(name);
            const { tables, sql } = schemaAnswers(
               connection,
               this.#held(connection),
               this.#onMiss,
            );
            const schemasOnly: InfoConnection = {
               name: connection.name,
               dialectName: connection.dialectName,
               getDigest: () => connection.getDigest(),
               fetchSchemaForTables: tables,
               fetchSchemaForSQLStruct: sql,
            };
            return schemasOnly as Connection;
         },
      };
   }
}

/** `connection`'s schema reads, answered from `held` and a miss as `onMiss` says. */
export function schemaAnswers(
   connection: InfoConnection,
   held: HeldSchemas,
   onMiss: OnMiss,
): SchemaAnswers {
   const missed = missedReads(connection, held, onMiss);
   return {
      tables: async (tables, options) => {
         const schemas: Record<string, TableSourceDef> = {};
         const errors: Record<string, string> = {};
         const misses: Record<string, string> = {};
         for (const [key, path] of Object.entries(tables)) {
            const answer = held.table(path);
            if (!answer) misses[key] = path;
            else if ("refused" in answer) errors[key] = answer.refused;
            else schemas[key] = answer.schema;
         }
         if (Object.keys(misses).length === 0) return { schemas, errors };
         const read = await missed.tables(misses, options);
         return {
            schemas: { ...read.schemas, ...schemas },
            errors: { ...read.errors, ...errors },
         };
      },
      sql: async (sentence, options) => {
         const answer = await held.sql(sentence.selectStr);
         if (!answer) return missed.sql(sentence, options);
         return "refused" in answer
            ? { error: answer.refused }
            : { structDef: answer.schema };
      },
   };
}

function missedReads(
   connection: InfoConnection,
   held: HeldSchemas,
   onMiss: OnMiss,
): SchemaAnswers {
   if (onMiss === "error") {
      const notHeld = (what: string) =>
         `No schema is held for ${what} on connection ${connection.name}, and this compile reads no database.`;
      return {
         tables: async (tables) => ({
            schemas: {},
            errors: Object.fromEntries(
               Object.entries(tables).map(([key, path]) => [
                  key,
                  notHeld(`table ${path}`),
               ]),
            ),
         }),
         sql: async () => ({ error: notHeld("a SQL source") }),
      };
   }
   const live: SchemaAnswers = {
      tables: (tables, options) =>
         readTableSchemas(connection, tables, options),
      sql: (sentence, options) => readSqlSchema(connection, sentence, options),
   };
   if (onMiss === READ_LIVE_UNRECORDED) return live;
   const connectionName = connection.name;
   const recorded = <A>(answer: A | undefined): A => {
      if (answer) return answer;
      throw new Error("A capture does not hold a read it was given.");
   };
   const fresh = (options: FetchSchemaOptions) => ({
      ...options,
      refreshTimestamp: nextRefreshTimestamp(),
   });
   const readTables = (
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ) =>
      refusedByPublisher(() =>
         live.tables(tables, fresh(options)).catch((error) => ({
            schemas: {} as Record<string, TableSourceDef>,
            errors: Object.fromEntries(
               Object.keys(tables).map((key) => [key, messageOf(error)]),
            ) as Record<string, string>,
         })),
      );
   return {
      tables: async (tables, options) => {
         const { answer: read, refused } = await readTables(tables, options);
         const forbidden = new Set<string>();
         const failed = Object.entries(tables).filter(
            ([key]) => !read.schemas[key],
         );
         for (const [key, path] of refused ? failed : []) {
            // Of several, each is asked for alone to tell which.
            const isIt =
               Object.keys(tables).length === 1 ||
               (await readTables({ [key]: path }, options)).refused;
            if (isIt) forbidden.add(key);
         }
         const schemas: Record<string, TableSourceDef> = {};
         const errors: Record<string, string> = {};
         for (const [key, path] of Object.entries(tables)) {
            const schema = read.schemas[key];
            if (!schema) markUnread(connection, path);
            onMiss.capture({
               connectionName,
               kind: "table",
               path,
               ...(schema
                  ? { schema }
                  : { error: read.errors[key] ?? "no schema" }),
               ...(forbidden.has(key) && { isForbidden: true as const }),
            });
            const answer = recorded(held.table(path));
            if ("refused" in answer) errors[key] = answer.refused;
            else schemas[key] = answer.schema;
         }
         return { schemas, errors };
      },
      sql: async (sentence, options) => {
         const asked = {
            connectionName,
            kind: "sql" as const,
            selectStr: sentence.selectStr,
         };
         const { answer: read, refused } = await refusedByPublisher(() =>
            live.sql(sentence, fresh(options)).catch((error) => ({
               error: messageOf(error),
               structDef: undefined,
            })),
         );
         if (!read.structDef) {
            markUnread(
               connection,
               sqlKey(sentence.connection, sentence.selectStr),
            );
         }
         onMiss.capture(
            read.structDef
               ? { ...asked, schema: read.structDef }
               : {
                    ...asked,
                    error: read.error,
                    ...(refused && { isForbidden: true as const }),
                 },
         );
         const answer = recorded(await held.sql(sentence.selectStr));
         return "refused" in answer
            ? { error: answer.refused }
            : { structDef: answer.schema };
      },
   };
}

const messageOf = (error: unknown) =>
   error instanceof Error ? error.message : String(error);
