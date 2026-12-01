// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind's read of its `storage=` tables, as their builds' sessions read
 * them, so each is held to the column contract its build recorded: on a
 * destination session of its own, read-only, the catalog as it is now.
 *
 * Never through the shared serve connection. Reading there right after a
 * build met a DuckLake attach made before the build's commit: `DESCRIBE
 * "lake"."<new table>"` failed with "Invalid Input Error: No snapshot found
 * in DuckLake", and the next `DESCRIBE` on that connection crashed Bun with a
 * segmentation fault (tests/component/materialization_storage_stacking
 * .component.spec.ts, its file-catalog fixture's serve connection, on the
 * first build's bind). A fresh read-only session sees the catalog as
 * committed and is closed with the read, so it never reaches that state.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../../api";
import { errMessage } from "../../../utils";
import type { ObservedColumns } from "../domain/types";
import {
   readDuckLakeCollations,
   readTableCollations,
   readTableColumns,
   withCollations,
} from "./database_column_read";
import {
   type IsolatedSessionConnection,
   isCatalogDestination,
   withDestinationSession,
} from "./materialization_build_session";
import { runAsInternalStatement } from "../../duckdb_lockdown";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import type { ManifestEntry } from "../domain/types";

type ReadConnection = Pick<Connection, "runSQL" | "dialectName">;

type ApiConnection = components["schemas"]["Connection"];

/** Where a bind reads a `storage=` destination's tables from (the environment). */
export interface StoredTableSite {
   getStorageDestination(destinationName: string): ApiConnection;
   getEnvironmentPath(): string;
}

/**
 * {@link readStoredTables} for manifest entries, by their key: each
 * `storage=` entry's table at its path in its destination (its schema, if
 * the destination names one). An entry with no destination is not read.
 */
export function readStoredEntries(
   site: StoredTableSite,
   entries: Readonly<Record<string, ManifestEntry>>,
   /** See {@link STORED_READ_BUDGET_MS}; a spec's shorter one. */
   budgetMs: number = STORED_READ_BUDGET_MS,
): Promise<Map<string, ObservedColumns>> {
   return readStoredTables(
      site,
      Object.entries(entries).flatMap(([key, entry]) => {
         const destinationName = entry.storageDestinationName;
         if (!destinationName) return [];
         let schema: string | undefined;
         try {
            schema = destinationSchemaOf(
               site.getStorageDestination(destinationName),
            );
         } catch {
            schema = undefined;
         }
         return [
            {
               key,
               destinationName,
               tablePath: storageTablePath(
                  destinationName,
                  entry.physicalTableName,
                  schema,
               ),
            },
         ];
      }),
      budgetMs,
   );
}

/**
 * How long one bind's read of its `storage=` tables may take, every
 * destination's together. Past it, a table not yet read is unread
 * (`timed_out`): its sources answer live, and the bind's retry reads it
 * again. Well under the minute a host gives a rebind request.
 */
export const STORED_READ_BUDGET_MS = 30_000;

/**
 * Each `storage=` table's columns and collations, read as its build's
 * session read them: on a destination session of its own (one per
 * destination, read-only), its `DESCRIBE` with no DuckLake rewrite, and its
 * collations. A table whose read fails, or whose destination does not open,
 * is unread, never judged.
 *
 * One destination's tables are read inside one read-only transaction, so
 * every read sees one snapshot of its catalog. Read one statement at a time
 * instead, each is a DuckLake transaction of its own, which fetches the
 * latest snapshot from the catalog database and, when a commit anywhere in
 * the catalog moved it, the whole catalog again: a bind over a catalog that
 * builds commit to took minutes. A statement that fails ends the
 * transaction (DuckDB refuses the rest of it), so the read rolls back and
 * pins a new one before the next.
 *
 * A DuckLake table's collations are not read from its definition
 * ({@link readDuckLakeCollations}); a DuckDB file destination's are.
 */
async function readStoredTables(
   site: StoredTableSite,
   tables: readonly {
      key: string;
      destinationName: string;
      tablePath: string;
   }[],
   budgetMs: number,
): Promise<Map<string, ObservedColumns>> {
   const out = new Map<string, ObservedColumns>();
   const deadline = Date.now() + budgetMs;
   const byDestination = new Map<string, typeof tables>();
   for (const t of tables) {
      byDestination.set(t.destinationName, [
         ...(byDestination.get(t.destinationName) ?? []),
         t,
      ]);
   }
   for (const [destinationName, own] of byDestination) {
      try {
         const destinationConnection =
            site.getStorageDestination(destinationName);
         await withDestinationSession(
            {
               destinationName,
               destinationConnection,
               environmentPath: site.getEnvironmentPath(),
            },
            { purpose: "bind", readOnly: true },
            async (session) => {
               const reading = own.map((t) => ({
                  key: t.key,
                  connectionName: "d",
                  tableName: t.tablePath,
               }));
               const snapshot = await pinSnapshot(session);
               try {
                  const open = async () => snapshot.connection;
                  const columns = await readTableColumns({
                     tables: reading,
                     connection: open,
                     asDescribed: true,
                     concurrency: 1,
                     deadline,
                  });
                  const collations = isCatalogDestination(destinationConnection)
                     ? await readDuckLakeCollations({
                          connection: snapshot.connection,
                          columns,
                          deadline,
                       })
                     : await readTableCollations({
                          tables: reading,
                          connection: open,
                          concurrency: 1,
                          deadline,
                       });
                  for (const [key, o] of withCollations(
                     reading,
                     columns,
                     collations,
                  )) {
                     out.set(key, o);
                  }
               } finally {
                  await snapshot.release();
               }
            },
         );
      } catch (err) {
         for (const t of own) {
            out.set(t.key, {
               unread: "connection_failed",
               detail: errMessage(err),
            });
         }
      }
   }
   return out;
}

const BEGIN_READ_ONLY = "BEGIN TRANSACTION READ ONLY";

/**
 * Open one read-only transaction on `session`, so the statements sent
 * through `connection` read one snapshot. A statement that fails rolls the
 * transaction back and opens another, so the next statement runs (on a
 * snapshot of its own). A transaction that does not open leaves each
 * statement in a transaction of its own, as before. `release` ends it.
 */
async function pinSnapshot(session: IsolatedSessionConnection): Promise<{
   connection: ReadConnection;
   release(): Promise<void>;
}> {
   const own = (sql: string) =>
      runAsInternalStatement(sql, () => session.runSQL(sql));
   let open = false;
   const begin = async () => {
      try {
         await own(BEGIN_READ_ONLY);
         open = true;
      } catch {
         open = false;
      }
   };
   const end = async (sql: "COMMIT" | "ROLLBACK") => {
      if (!open) return;
      open = false;
      try {
         await own(sql);
      } catch {
         // The session rolls back whatever is left open when it closes.
      }
   };
   await begin();
   return {
      connection: {
         dialectName: session.dialectName,
         runSQL: async (sql, options) => {
            try {
               return await session.runSQL(sql, options);
            } catch (err) {
               if (open) {
                  await end("ROLLBACK");
                  await begin();
               }
               throw err;
            }
         },
      },
      release: () => end("COMMIT"),
   };
}
