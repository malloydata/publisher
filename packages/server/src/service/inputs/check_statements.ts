// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a check sends to a database, told statement by statement: which
 * connection, how long it took and what it cost, never its text nor a table's
 * name. A limit on checks would be set from this.
 */

import type { Connection } from "@malloydata/malloy";
import { logger } from "../../logger";
import {
   connectionTypeOf,
   managedSchemasOf,
   recordConnectionType,
} from "../connections/connection_type";
import { withStatementDeadline } from "../sessions/scope";
import { nativeTypes } from "./read_inputs";

interface Outcome {
   failed: boolean;
   /** What the database says it read, where it says so. */
   queryCostBytes?: number;
}

interface CheckStatement extends Outcome {
   environmentId: string;
   connectionName: string;
   /**
    * One catalog query, one describe, or Malloy's read of one table's schema;
    * the last two may take more than one round trip.
    */
   kind: "catalog" | "describe" | "schema";
   /** With its wait for a session, where the database's are limited. */
   durationMs: number;
}

const logStatement = (statement: CheckStatement): void => {
   logger.info("Sent a statement to check inputs", { ...statement });
};

type OpenConnection = Parameters<typeof nativeTypes>[0];
type Describe = Parameters<typeof nativeTypes>[1];

/** How long an open or a describe may take. The other two have limits of their own. */
const LIMIT_MS = 15_000;

/** The methods that read a schema past the cache, and whether an answer is an error. */
const SCHEMA_READS: Record<string, ((answer: unknown) => boolean) | undefined> =
   {
      fetchTableSchema: (answer) => typeof answer === "string",
      uncachedSchemaRead: (answer) =>
         Object.keys((answer as { errors: object }).errors).length > 0,
      fetchSelectSchema: (answer) => typeof answer === "string",
      uncachedSqlRead: (answer) =>
         (answer as { error?: string }).error !== undefined,
   };

/**
 * {@link nativeTypes}, with each statement it sends told to `tell`. An open or
 * a describe that gives no answer within `limitMs` fails, so one table that
 * hangs does not keep what was read of the others.
 */
export function toldNativeTypes(
   environmentId: string,
   connection: OpenConnection,
   describe: Describe,
   tell: (statement: CheckStatement) => void = logStatement,
   limitMs = LIMIT_MS,
): ReturnType<typeof nativeTypes> {
   const limited = <T>(op: () => Promise<T>): Promise<T> =>
      withStatementDeadline(
         limitMs,
         op,
         () => new Error(`no answer within ${limitMs / 1000} seconds`),
      );
   const timed = async <T>(
      connectionName: string,
      kind: CheckStatement["kind"],
      send: () => Promise<T>,
      /** Undefined: nothing was sent. */
      outcome: (answer: T) => Outcome | undefined,
   ): Promise<T> => {
      const began = performance.now();
      const told = (of: Outcome | undefined) => {
         if (!of) return;
         tell({
            environmentId,
            connectionName,
            kind,
            durationMs: Math.round(performance.now() - began),
            ...of,
         });
      };
      try {
         const answer = await send();
         told(outcome(answer));
         return answer;
      } catch (error) {
         told({ failed: true });
         throw error;
      }
   };
   /** Only stops waiting: a query may wait for the same open, so none is cancelled. */
   const opened = (name: string): Promise<Connection> => {
      const opening = connection(name);
      return limited(() => opening);
   };
   /** Each told connection's own, which a describe gets: it is told as one. */
   const own = new WeakMap<Connection, { name: string; open: Connection }>();
   const told = (name: string, open: Connection): Connection => {
      const runSQL: Connection["runSQL"] = (sql, options) =>
         timed(
            name,
            "catalog",
            () => open.runSQL(sql, options),
            ({ runStats }) => ({
               failed: false,
               ...(runStats?.queryCostBytes !== undefined
                  ? { queryCostBytes: runStats.queryCostBytes }
                  : {}),
            }),
         );
      const proxy = new Proxy(open, {
         get(target, prop) {
            if (prop === "runSQL") return runSQL;
            const value = Reflect.get(target, prop, target) as unknown;
            // uncached_schema_read.ts knows Malloy's own fetches by identity.
            if (
               typeof value !== "function" ||
               prop === "fetchSchemaForTables" ||
               prop === "fetchSchemaForSQLStruct"
            ) {
               return value;
            }
            const bound = (value as (...a: unknown[]) => unknown).bind(target);
            const failed = SCHEMA_READS[String(prop)];
            return failed
               ? (...args: unknown[]) =>
                    timed(
                       name,
                       "schema",
                       async () => bound(...args),
                       (answer) => ({ failed: failed(answer) }),
                    )
               : bound;
         },
      });
      own.set(proxy, { name, open });
      // Recorded per object, and a catalog read asks for it.
      const schemas = managedSchemasOf(open);
      return recordConnectionType(proxy, connectionTypeOf(open), {
         managed: schemas !== undefined,
         ...(schemas && { schemas }),
      });
   };
   return nativeTypes(
      async (name) => told(name, await opened(name)),
      (proxy, sql) => {
         const { name, open } = own.get(proxy)!;
         return timed(
            name,
            "describe",
            () => limited(() => describe(open, sql)),
            (types) =>
               "unsupported" in types
                  ? undefined
                  : { failed: "failed" in types },
         );
      },
      true,
   );
}
