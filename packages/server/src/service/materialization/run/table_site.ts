// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where a materialized table's marks are read: the source's own connection
 * for a database table, or a session attached read-write to its storage
 * destination for a stored one. Used by the ownership check and mark
 * (table_ownership.ts) and the drop's guards (reclaimer.ts). Each call
 * opens and closes its own destination
 * session; a database site runs on the connection it is given.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import type { ApiConnection } from "../../package/model";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import { managedConfigFor, onWritableConnection } from "./managed_build";
import { withDestinationSession } from "./materialization_build_session";
import { STORAGE_DIALECT } from "../domain/dialect";
import { resultRows } from "./build_read_cost";

/** A table's site, in its dialect. */
export interface TableSite {
   dialect: string;
   /** The unquoted segments of a relation's full path. */
   segments(name: string): string[];
   run(sql: string): Promise<Record<string, unknown>[]>;
}

/** A database table's site: the source's own connection. */
export function databaseTableSite(
   connection: Pick<MalloyConnection, "runSQL" | "dialectName">,
   runOptions: Record<string, unknown> = {},
): TableSite {
   return {
      dialect: connection.dialectName,
      segments: (name) => name.split("."),
      // Runs the ownership mark (`COMMENT ON TABLE`) as well as the probe,
      // which reads a row per place one name resolves: a `rowLimit` would
      // wrap the mark in a SELECT on Trino and Presto.
      // eslint-disable-next-line no-restricted-syntax
      run: async (sql) => resultRows(await connection.runSQL(sql, runOptions)),
   };
}

/**
 * A stored table's site: a session with the destination attached under its
 * own name, so a relation's path is the one the build wrote.
 */
export function storageTableSite(
   destinationName: string,
   destinationConnection: ApiConnection,
   session: { runSQL(sql: string): Promise<unknown> },
): TableSite {
   const schema = destinationSchemaOf(destinationConnection);
   return {
      dialect: STORAGE_DIALECT,
      segments: (name) =>
         storageTablePath(destinationName, name, schema).split("."),
      // The mark and the probe, as on a database site; the session reads
      // whole (createIsolatedBuildSession).
      // eslint-disable-next-line no-restricted-syntax
      run: async (sql) => resultRows(await session.runSQL(sql)),
   };
}

/** What reaching a table's site needs from the run or the sweep. */
export interface TableSiteContext {
   /** The source connection a database table lives on, or undefined. */
   connectionFor(
      connectionName: string,
   ): Promise<MalloyConnection | undefined> | MalloyConnection | undefined;
   /** A destination's config, or undefined when it is no longer configured. */
   destinationFor(destinationName: string): ApiConnection | undefined;
   environmentPath: string;
   /** Options every database statement carries (query metadata). */
   runOptions?(connectionName: string): Record<string, unknown>;
   /**
    * A connection's config, which says whether it is a managed DuckLake
    * catalog: a write at its site runs on a read-write session
    * ({@link onWritableConnection}). Absent, every site is the connection.
    */
   apiConnectionFor?(connectionName: string): ApiConnection;
   /** The storage destinations a managed connection's write may take credentials from (managed_build.ts). */
   storageDestinations?(): readonly ApiConnection[];
}

/**
 * Run `fn` at the site of the table `target` names: on its connection, or on
 * a session attached to its destination for the call. Undefined when the
 * site cannot be reached (an unloaded connection, a destination no longer
 * configured). On a managed connection, refused for a table outside the
 * schemas a build may write (managed_build.ts, managedConfigFor).
 */
export async function atTableSite<T>(
   target: {
      physicalTableName: string;
      connectionName: string;
      storageDestinationName?: string;
   },
   context: TableSiteContext,
   fn: (site: TableSite) => Promise<T>,
   options: {
      /**
       * `fn` writes (an ownership mark), or reads a stamp as the build does:
       * on a managed DuckLake connection, whose serve attach is read-only
       * and may refuse a catalog probe, it runs on a read-write session.
       */
      write?: boolean;
   } = {},
): Promise<T | undefined> {
   const destinationName = target.storageDestinationName;
   if (destinationName) {
      const destinationConnection = context.destinationFor(destinationName);
      if (!destinationConnection) return undefined;
      return withDestinationSession(
         {
            destinationName,
            destinationConnection,
            environmentPath: context.environmentPath,
         },
         { purpose: "view" },
         (session) =>
            fn(
               storageTableSite(
                  destinationName,
                  destinationConnection,
                  session,
               ),
            ),
      );
   }
   const connection = await context.connectionFor(target.connectionName);
   if (!connection) return undefined;
   const runOptions = context.runOptions?.(target.connectionName);
   const apiConnectionFor = context.apiConnectionFor;
   if (!options.write || !apiConnectionFor) {
      if (apiConnectionFor) {
         managedConfigFor(
            { getApiConnection: (name) => apiConnectionFor(name) },
            target.connectionName,
            target.physicalTableName,
         );
      }
      return fn(databaseTableSite(connection, runOptions));
   }
   return onWritableConnection(
      {
         getApiConnection: (name) => apiConnectionFor(name),
         getEnvironmentPath: () => context.environmentPath,
         listStorageDestinations: () => context.storageDestinations?.() ?? [],
      },
      target.connectionName,
      target.physicalTableName,
      connection,
      (writable) => fn(databaseTableSite(writable, runOptions)),
   );
}

/** How long {@link destinationTableExists} waits before it answers "unknown". */
export const DESTINATION_PROBE_TIMEOUT_MS = 10_000;

/**
 * Whether a table (not a view) named `physicalTableName` exists in storage
 * destination `destinationName`, read on a session that attaches it
 * READ-ONLY, so looking never creates a file or a catalog. Undefined when
 * it cannot be told: the destination is not configured, nothing is attached
 * (no DuckDB file, no DuckLake catalog), its catalog may hide tables, the
 * probe failed, or it took longer than `timeoutMs` (the session is then
 * interrupted). Never throws.
 */
export async function destinationTableExists(
   context: Pick<TableSiteContext, "destinationFor" | "environmentPath">,
   destinationName: string,
   physicalTableName: string,
   probe: (
      site: TableSite,
      physicalTableName: string,
   ) => Promise<boolean | undefined>,
   timeoutMs = DESTINATION_PROBE_TIMEOUT_MS,
): Promise<boolean | undefined> {
   const destinationConnection = context.destinationFor(destinationName);
   if (!destinationConnection) return undefined;
   const abort = new AbortController();
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timedOut = new Promise<undefined>((resolve) => {
      timer = setTimeout(() => {
         abort.abort();
         resolve(undefined);
      }, timeoutMs);
   });
   const probed = withDestinationSession(
      {
         destinationName,
         destinationConnection,
         environmentPath: context.environmentPath,
      },
      { purpose: "probe", readOnly: true, signal: abort.signal },
      async (session) => {
         // Nothing attached (no DuckDB file, no DuckLake catalog): unknown.
         // One row, a count.
         const attached = resultRows(
            // eslint-disable-next-line no-restricted-syntax
            await session.runSQL(
               `SELECT count(*)::INTEGER AS n FROM duckdb_databases() WHERE database_name = '${destinationName.replace(/'/g, "''")}'`,
            ),
         );
         if (Number(attached[0]?.n ?? 0) === 0) return undefined;
         return probe(
            storageTableSite(destinationName, destinationConnection, session),
            physicalTableName,
         );
      },
   ).catch((error: unknown) => {
      // Past the deadline the interrupted session's error is expected; the
      // caller reports the timeout. Any other failure (the session could not
      // be opened, the attach or the probe failed) is unknown, with its code.
      if (!abort.signal.aborted) {
         logger.warn(
            "Could not probe a storage destination's table: whether it exists is unknown",
            {
               storageDestinationName: destinationName,
               physicalTableName,
               code: errorCodeOf(error),
            },
         );
      }
      return undefined;
   });
   try {
      return await Promise.race([probed, timedOut]);
   } finally {
      clearTimeout(timer);
   }
}
