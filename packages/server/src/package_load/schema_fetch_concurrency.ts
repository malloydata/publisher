// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { FetchSchemaOptions, InfoConnection } from "@malloydata/malloy";
import { BaseConnection } from "@malloydata/malloy/connection";
import { errMessage } from "../utils";

/**
 * Most table reads one request keeps in flight on one connection. Four
 * overlaps the round trips of a remote warehouse, which is where the time
 * goes, without opening a burst of sessions: a pooled driver holds a
 * handful, and a warehouse rate-limits metadata calls per account.
 */
export const SCHEMA_FETCH_CONCURRENCY = 4;

export type SchemaFetchResult = {
   schemas: Record<string, unknown>;
   errors: Record<string, string>;
};

const defaultFetchSchemaForTables = BaseConnection.prototype
   .fetchSchemaForTables as unknown;

/**
 * Malloy's `BaseConnection.fetchSchemaForTables` awaits one table at a time,
 * so a request for N tables costs N round trips in a row. This reads them at
 * most {@link SCHEMA_FETCH_CONCURRENCY} at a time by asking the same method
 * for one table per call, so Malloy's own path validation, schema cache and
 * error text apply to each table as before.
 *
 * Only a connection that uses Malloy's default method is split. One that
 * overrides it (a batching driver, the WASM DuckDB, a wrapper) keeps its own
 * single call with every table, and so does a DuckDB connection: it is
 * in-process and serializes its reads on one connection, so overlapping them
 * only adds contention.
 *
 * The result has the shape of the single call: `schemas` and `errors` keyed
 * by table key, in the order the keys were requested. A table whose read
 * fails is reported under its key and does not fail the others.
 */
export async function fetchSchemaForTablesBounded(
   conn: InfoConnection,
   tables: Record<string, string>,
   options: FetchSchemaOptions,
): Promise<SchemaFetchResult> {
   const keys = Object.keys(tables);
   const usesDefaultMethod =
      (conn.fetchSchemaForTables as unknown) === defaultFetchSchemaForTables;
   if (
      !usesDefaultMethod ||
      conn.dialectName === "duckdb" ||
      keys.length <= 1
   ) {
      return (await conn.fetchSchemaForTables(
         tables,
         options,
      )) as SchemaFetchResult;
   }
   const answers = new Array<
      { schema: unknown } | { error: string } | undefined
   >(keys.length);
   let next = 0;
   const worker = async (): Promise<void> => {
      while (next < keys.length) {
         const i = next++;
         const key = keys[i];
         try {
            const one = await conn.fetchSchemaForTables(
               { [key]: tables[key] },
               options,
            );
            answers[i] =
               one.schemas[key] !== undefined
                  ? { schema: one.schemas[key] }
                  : { error: one.errors[key] ?? "No schema returned" };
         } catch (error) {
            answers[i] = { error: errMessage(error) };
         }
      }
   };
   await Promise.all(
      Array.from(
         { length: Math.min(SCHEMA_FETCH_CONCURRENCY, keys.length) },
         worker,
      ),
   );
   const result: SchemaFetchResult = { schemas: {}, errors: {} };
   keys.forEach((key, i) => {
      const answer = answers[i]!;
      if ("schema" in answer) result.schemas[key] = answer.schema;
      else result.errors[key] = answer.error;
   });
   return result;
}
